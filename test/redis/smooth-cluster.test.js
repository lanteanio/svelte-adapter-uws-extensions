// Unit tests for the smooth cluster coordinator (redis/smooth-cluster.js): the
// relay transport (command-forward, correlated sync request/reply, broadcast
// fan-out, targeted ack, leave - all with echo suppression), the epoch-numbered
// ownership lease of the SmoothCluster ownershipVersion 1 contract, and the
// fencing that publishes an owner's output only while its tenure is live. Two
// coordinators share ONE mock Redis client so a publish on one reaches the
// other's subscriber - the same single-process two-instance shape the
// cursor/pubsub/crdt unit tests use. The Lua scripts themselves run on real
// Redis in test/integration/redis/smooth-cluster.test.js.

import Redis from 'ioredis';
import { describe, it, expect, beforeEach, afterEach, vi } from 'vitest';
import { SMOOTH_TOPIC_PREFIX, CELL_TOPIC_PREFIX } from 'svelte-adapter-uws/plugins/smooth';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { createSmoothCluster } from '../../src/redis/smooth-cluster.js';
import { EXTENSIONS_ERROR_IDS } from '../../src/error-registry.js';
import { SUBSCRIBER_RESTORED } from '../../src/shared/redis-subscriber.js';
import { registeredRecord } from '../helpers/diagnostic-line.js';
import { setRuntimeEnv, resetRuntimeEnv } from '../../src/shared/runtime.js';

/** Let the deferred subscribe + publish + synchronous delivery settle. */
const settle = async () => {
	for (let i = 0; i < 5; i++) await Promise.resolve();
	await new Promise((r) => setTimeout(r, 0));
	for (let i = 0; i < 5; i++) await Promise.resolve();
};

/** Wait until the mock server clock has moved past the current millisecond. */
const nextMillisecond = () => new Promise((r) => setTimeout(r, 2));

/** Epoch order: compare length, then characters (never as numbers). */
const epochOrder = (a, b) => a.length !== b.length ? a.length - b.length : a === b ? 0 : a < b ? -1 : 1;

/** A recording handler set for one coordinator. */
function recorder() {
	const commands = [];
	const syncs = [];
	const syncReplies = [];
	const broadcasts = [];
	const acks = [];
	const leaves = [];
	const shoots = [];
	return {
		commands, syncs, syncReplies, broadcasts, acks, leaves, shoots,
		handlers: {
			onCommand: (wireTopic, identity, originInstance, batch) => commands.push({ wireTopic, identity, originInstance, batch }),
			onSync: (wireTopic, identity, originInstance, corr) => syncs.push({ wireTopic, identity, originInstance, corr }),
			onSyncReply: (wireTopic, corr, payload, epoch) => syncReplies.push({ wireTopic, corr, payload, epoch }),
			onBroadcast: (wireTopic, event, data, excludeIdentity, seq, ownerInstance, epoch) => broadcasts.push({ wireTopic, event, data, excludeIdentity, seq, ownerInstance, epoch }),
			onAck: (wireTopic, identity, payload, epoch) => acks.push({ wireTopic, identity, payload, epoch }),
			onLeave: (wireTopic, identity, originInstance) => leaves.push({ wireTopic, identity, originInstance }),
			onShoot: (wireTopic, identity, originInstance, payload) => shoots.push({ wireTopic, identity, originInstance, payload })
		}
	};
}

/** Count the fenced publish script calls made through a mock client. */
function countFencedPublishes(client) {
	const evalSpy = vi.spyOn(client.redis, 'eval');
	return () => evalSpy.mock.calls.filter(([script]) => /-- SMOOTH_(?:ROUTED_)?PUBLISH/.test(script)).length;
}

describe('createSmoothCluster relay', () => {
	let client;
	let a;
	let b;
	let ra;
	let rb;

	beforeEach(() => {
		client = mockRedisClient('smoothtest:');
		a = createSmoothCluster(client);
		b = createSmoothCluster(client);
		ra = recorder();
		rb = recorder();
		a.onMessage(ra.handlers);
		b.onMessage(rb.handlers);
	});
	afterEach(() => {
		a.destroy();
		b.destroy();
		vi.restoreAllMocks();
	});

	it('declares the SmoothCluster ownershipVersion 1 contract', () => {
		expect(a.ownershipVersion).toBe(1);
	});

	it('requires valid local room topics and an explicit room list for sharded delivery', () => {
		expect(() => createSmoothCluster(client, { roomTopics: [''] })).toThrow(/roomTopics/);
		expect(() => createSmoothCluster(client, { shardedRooms: 'publish' })).toThrow(/roomTopics/);
		expect(() => createSmoothCluster(client, { roomTopics: [], shardedRooms: 'yes' })).toThrow(/shardedRooms/);
	});

	it('gives each instance a distinct relay identity', () => {
		expect(typeof a.instanceId).toBe('string');
		expect(a.instanceId).not.toBe(b.instanceId);
	});

	it('forwards a command batch to the OTHER instance and echo-suppresses its own', async () => {
		a.relayCommand('__smooth:room:1', 'player-1', a.instanceId, [{ id: 1 }, { id: 2 }]);
		await settle();
		expect(rb.commands).toEqual([
			{ wireTopic: '__smooth:room:1', identity: 'player-1', originInstance: a.instanceId, batch: [{ id: 1 }, { id: 2 }] }
		]);
		expect(ra.commands).toEqual([]); // sender does not receive its own relay
	});

	it('forwards 256 command batches per player and room every 400 ms and drops the rest', async () => {
		let clock = 1000;
		setRuntimeEnv({ clock: { monotonic: () => clock } });
		const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
		try {
			let id = 0;
			const flood = (topic, player, count) => {
				for (let i = 0; i < count; i++) a.relayCommand(topic, player, a.instanceId, [{ id: ++id }]);
			};
			const received = async () => {
				await settle();
				const counts = {};
				for (const { wireTopic, identity } of rb.commands.splice(0)) {
					const key = wireTopic + ' ' + identity;
					counts[key] = (counts[key] ?? 0) + 1;
				}
				return counts;
			};
			flood('__smooth:arena', 'secret-player', 256);
			expect(warn).not.toHaveBeenCalled();
			flood('__smooth:arena', 'secret-player', 68);
			// A cell of the room shares its count; other rooms and players do not.
			flood('__smoothcell:arena#1,2', 'secret-player', 5);
			flood('__smooth:arena2', 'secret-player', 3);
			flood('__smooth:arena', 'p2', 3);
			a.relayShoot('__smooth:arena', 'secret-player', a.instanceId, { cmd: 1, reach: 1, rewindAge: 0 });
			a.relayLeave('__smooth:arena', 'secret-player', a.instanceId);
			expect(await received()).toEqual({ '__smooth:arena secret-player': 256, '__smooth:arena2 secret-player': 3, '__smooth:arena p2': 3 });
			expect(rb.shoots).toHaveLength(1);
			expect(rb.leaves).toHaveLength(1);
			expect(warn).toHaveBeenCalledTimes(1);
			expect(warn.mock.calls[0][0]).not.toMatch(/arena|secret-player/);
			expect(registeredRecord(warn.mock.calls[0][0], EXTENSIONS_ERROR_IDS.SMOOTH_COMMANDS_DROPPED).attributes).toEqual({ batches: 1 });

			clock += 399;
			flood('__smooth:arena', 'secret-player', 1);
			expect(await received()).toEqual({});
			clock += 1;
			flood('__smooth:arena', 'secret-player', 264);
			expect(await received()).toEqual({ '__smooth:arena secret-player': 256 });
			expect(warn).toHaveBeenCalledTimes(1);

			// A quiet minute ends the streak.
			clock += 60_000;
			flood('__smooth:arena', 'secret-player', 257);
			expect(registeredRecord(warn.mock.calls[1][0], EXTENSIONS_ERROR_IDS.SMOOTH_COMMANDS_DROPPED).attributes).toEqual({ batches: 83 });
			clock += 60_000;
			a.destroy();
			flood('__smooth:arena', 'secret-player', 264);
			expect(warn).toHaveBeenCalledTimes(2);
		} finally {
			resetRuntimeEnv();
		}
	});

	it('forwards 256 shots per player and room every 400 ms, counted apart from commands', async () => {
		let clock = 1000;
		setRuntimeEnv({ clock: { monotonic: () => clock } });
		const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
		try {
			let shot = 0;
			const fire = (topic, player, count) => {
				for (let i = 0; i < count; i++) a.relayShoot(topic, player, a.instanceId, { cmd: ++shot, reach: 1, rewindAge: 0 });
			};
			const received = async (player) => {
				await settle();
				return rb.shoots.splice(0).filter((frame) => frame.identity === player).map((frame) => frame.payload.cmd);
			};
			fire('__smooth:arena', 'secret-player', 256);
			expect(warn).not.toHaveBeenCalled();
			fire('__smoothcell:arena#1,2', 'secret-player', 1744);
			fire('__smooth:arena', 'p2', 3);
			fire('__smooth:arena2', 'secret-player', 1);
			for (let id = 1; id <= 256; id++) a.relayCommand('__smooth:arena', 'secret-player', a.instanceId, [{ id }]);
			await settle();
			expect(rb.commands).toHaveLength(256);
			expect(rb.shoots.filter((frame) => frame.identity === 'p2')).toHaveLength(3);
			expect(await received('secret-player')).toEqual([...Array.from({ length: 256 }, (_, i) => i + 1), 2004]);
			expect(warn).toHaveBeenCalledTimes(1);
			expect(warn.mock.calls[0][0]).not.toMatch(/arena|secret-player/);
			expect(registeredRecord(warn.mock.calls[0][0], EXTENSIONS_ERROR_IDS.SMOOTH_SHOTS_DROPPED).attributes).toEqual({ shots: 1 });

			clock += 400;
			fire('__smooth:arena', 'secret-player', 1);
			expect(await received('secret-player')).toEqual([2005]);
		} finally {
			resetRuntimeEnv();
		}
	});

	it('keeps every command of a player at a normal rate while the relay waits for Redis', async () => {
		let clock = 1000;
		const gate = Promise.withResolvers();
		const duplicate = client.duplicate.bind(client);
		vi.spyOn(client, 'duplicate').mockImplementationOnce((...args) => {
			const sub = duplicate(...args);
			const subscribe = sub.subscribe.bind(sub);
			sub.subscribe = async (...channels) => { await gate.promise; return subscribe(...channels); };
			return sub;
		});
		setRuntimeEnv({ clock: { monotonic: () => clock } });
		const c = createSmoothCluster(client);
		try {
			c.onMessage({});
			// Five seconds at 60 per second, more than one window's 256.
			for (let id = 1; id <= 300; id++) {
				c.relayCommand('__smooth:arena', 'p1', c.instanceId, [{ id }]);
				clock += 1000 / 60;
			}
			await settle();
			expect(rb.commands).toEqual([]);
			gate.resolve();
			await settle();
			expect(rb.commands.map((frame) => frame.batch[0].id)).toEqual(Array.from({ length: 300 }, (_, i) => i + 1));
		} finally {
			resetRuntimeEnv();
			c.destroy();
		}
	});

	it('forwards a shot to the OTHER instance (durations payload) and echo-suppresses its own', async () => {
		const payload = { cmd: { aim: 0.5 }, reach: 120, rewindAge: 47, detect: { minUplink: 10, maxUplink: 12, divergence: 2 } };
		b.relayShoot('__smooth:room:1', 'shooter-9', b.instanceId, payload);
		await settle();
		expect(ra.shoots).toEqual([
			{ wireTopic: '__smooth:room:1', identity: 'shooter-9', originInstance: b.instanceId, payload }
		]);
		expect(rb.shoots).toEqual([]); // the forwarding edge does not receive its own relay
	});

	it('ignores a forwarded shot with a non-object payload', async () => {
		a.relayShoot('__smooth:room:1', 'shooter-9', a.instanceId, 'not-an-object');
		await settle();
		expect(rb.shoots).toEqual([]);
	});

	it('routes a sync request to peers and a correlated, targeted reply with the owner epoch back to the requester only', async () => {
		const { epoch } = await a.acquireOwner('__smooth:room:1');
		// B cold-joins: requests the catalog with a correlation id.
		b.requestSync('__smooth:room:1', 'player-2', b.instanceId, 'corr-1');
		await settle();
		expect(ra.syncs).toEqual([
			{ wireTopic: '__smooth:room:1', identity: 'player-2', originInstance: b.instanceId, corr: 'corr-1' }
		]);
		expect(rb.syncs).toEqual([]); // requester does not answer itself

		// A (the owner) replies, targeted at B and correlated by corr-1.
		a.sendSyncReply('__smooth:room:1', 'corr-1', b.instanceId, { ack: 7, states: [{ key: 'k', data: { x: 1 } }] }, epoch);
		await settle();
		expect(rb.syncReplies).toEqual([
			{ wireTopic: '__smooth:room:1', corr: 'corr-1', payload: { ack: 7, states: [{ key: 'k', data: { x: 1 } }] }, epoch }
		]);
		expect(ra.syncReplies).toEqual([]); // not addressed to A
	});

	it('does not deliver a sync reply addressed to a different instance', async () => {
		const { epoch } = await a.acquireOwner('__smooth:room:1');
		a.sendSyncReply('__smooth:room:1', 'corr-x', 'some-other-instance', { ack: 1, states: [] }, epoch);
		await settle();
		expect(rb.syncReplies).toEqual([]);
		expect(ra.syncReplies).toEqual([]);
	});

	it('fans out a broadcast to the other instance with its event, data, exclude, seq, owner and epoch', async () => {
		const { epoch } = await a.acquireOwner('__smooth:room:1');
		a.relayBroadcast('__smooth:room:1', 'update', { key: 'k', data: { hp: 50 } }, 'player-1', 42, epoch);
		await settle();
		expect(rb.broadcasts).toEqual([
			{ wireTopic: '__smooth:room:1', event: 'update', data: { key: 'k', data: { hp: 50 } }, excludeIdentity: 'player-1', seq: 42, ownerInstance: a.instanceId, epoch }
		]);
		expect(ra.broadcasts).toEqual([]); // owner emits locally; echo-suppressed on the relay
	});

	it('carries an undefined excludeIdentity through a broadcast (global event)', async () => {
		const { epoch } = await a.acquireOwner('__smooth:room:1');
		a.relayBroadcast('__smooth:room:1', 'event', { kind: 'kill' }, undefined, 1, epoch);
		await settle();
		expect(rb.broadcasts).toHaveLength(1);
		expect(rb.broadcasts[0].excludeIdentity).toBeUndefined();
		expect(rb.broadcasts[0].seq).toBe(1);
	});

	it('routes an ack with the owner epoch to the target instance only', async () => {
		const { epoch } = await a.acquireOwner('__smooth:room:1');
		// A (owner) acks player-2, whose client is on B.
		a.relayAck('__smooth:room:1', 'player-2', b.instanceId, { ack: 9 }, epoch);
		await settle();
		expect(rb.acks).toEqual([
			{ wireTopic: '__smooth:room:1', identity: 'player-2', payload: { ack: 9 }, epoch }
		]);
		expect(ra.acks).toEqual([]); // not addressed to A
	});

	it('does not deliver an ack addressed to a different instance', async () => {
		const { epoch } = await a.acquireOwner('__smooth:room:1');
		a.relayAck('__smooth:room:1', 'player-2', 'some-other-instance', { ack: 9 }, epoch);
		await settle();
		expect(rb.acks).toEqual([]);
		expect(ra.acks).toEqual([]);
	});

	it('tells the owner which leave an erasure sent', async () => {
		const seen = [];
		a.onMessage({ onLeave: (...args) => seen.push(args) });
		b.relayLeave('__smooth:room:1', 'gone', b.instanceId);
		b.relayLeave('__smooth:room:1', 'erased', b.instanceId, true);
		await settle();
		expect(seen).toEqual([
			['__smooth:room:1', 'gone', b.instanceId, false],
			['__smooth:room:1', 'erased', b.instanceId, true]
		]);
	});

	it('relays a leave to the OTHER instance (the owner)', async () => {
		b.relayLeave('__smooth:room:1', 'player-2', b.instanceId);
		await settle();
		expect(ra.leaves).toEqual([
			{ wireTopic: '__smooth:room:1', identity: 'player-2', originInstance: b.instanceId }
		]);
		expect(rb.leaves).toEqual([]); // sender echo-suppressed
	});

	it('accepts a `__smooth:`-prefixed wire topic (not rejected by a system-topic gate)', async () => {
		// Regression guard for the validator divergence: the entity wire topic is
		// `__`-prefixed and travels as an envelope field, so it must pass the
		// shape check rather than be dropped by the `__`-prefix system-topic gate.
		a.relayCommand('__smooth:lobby', 'p', a.instanceId, [{ id: 1 }]);
		await settle();
		expect(rb.commands).toHaveLength(1);
		expect(rb.commands[0].wireTopic).toBe('__smooth:lobby');
	});

	it('stops delivering after destroy', async () => {
		b.destroy();
		a.relayCommand('__smooth:room:1', 'p', a.instanceId, [{ id: 1 }]);
		await settle();
		expect(rb.commands).toEqual([]);
	});

	it('drops owner frames that carry no canonical epoch', async () => {
		const channel = client.key('smooth:events');
		const frames = [
			{ i: 'peer', k: 'bc', t: '__smooth:room:1', e: 'update', d: {}, s: 1 },
			{ i: 'peer', k: 'bc', t: '__smooth:room:1', e: 'update', d: {}, s: 2, ep: '07' },
			{ i: 'peer', k: 'bc', t: '__smooth:room:1', e: 'update', d: {}, s: 3, ep: 7 },
			{ i: 'peer', k: 'ack', t: '__smooth:room:1', id: 'p', to: b.instanceId, p: {} },
			{ i: 'peer', k: 'srep', t: '__smooth:room:1', c: 'corr', to: b.instanceId, p: {}, ep: '' }
		];
		for (const frame of frames) await client.redis.publish(channel, JSON.stringify(frame));
		await settle();
		expect(rb.broadcasts).toEqual([]);
		expect(rb.acks).toEqual([]);
		expect(rb.syncReplies).toEqual([]);
		await client.redis.publish(channel, JSON.stringify({ i: 'peer', k: 'bc', t: '__smooth:room:1', e: 'update', d: {}, s: 4, ep: '7' }));
		await settle();
		expect(rb.broadcasts.map((f) => f.seq)).toEqual([4]);
	});
});

describe('createSmoothCluster fenced output', () => {
	let client;
	let a;
	let b;
	let ra;
	let rb;

	beforeEach(() => {
		client = mockRedisClient('smoothfence:');
		a = createSmoothCluster(client);
		b = createSmoothCluster(client);
		ra = recorder();
		rb = recorder();
		a.onMessage(ra.handlers);
		b.onMessage(rb.handlers);
	});
	afterEach(() => {
		a.destroy();
		b.destroy();
		vi.restoreAllMocks();
	});

	it('publishes nothing for an epoch that holds no live lease', async () => {
		a.relayBroadcast('__smooth:room:1', 'update', { key: 'k' }, undefined, 0, '12345');
		a.relayAck('__smooth:room:1', 'p', b.instanceId, { id: 1 }, '12345');
		a.sendSyncReply('__smooth:room:1', 'corr', b.instanceId, { ack: 0, states: [] }, '12345');
		await settle();
		expect(rb.broadcasts).toEqual([]);
		expect(rb.acks).toEqual([]);
		expect(rb.syncReplies).toEqual([]);
	});

	it('drops a replaced owner\'s late output and delivers its successor\'s', async () => {
		const T = '__smooth:room:takeover';
		const first = await a.acquireOwner(T);
		expect(await a.releaseOwner(T, first.epoch)).toBe(true);
		const second = await b.acquireOwner(T);
		expect(epochOrder(second.epoch, first.epoch)).toBeGreaterThan(0);

		// A still believes it owns T and keeps emitting under its old tenure.
		a.relayBroadcast(T, 'update', { key: 'k', data: 'stale' }, undefined, 9, first.epoch);
		a.relayAck(T, 'p', b.instanceId, { id: 3 }, first.epoch);
		b.relayBroadcast(T, 'update', { key: 'k', data: 'fresh' }, undefined, 0, second.epoch);
		await settle();
		expect(rb.broadcasts).toEqual([]);
		expect(rb.acks).toEqual([]);
		expect(ra.broadcasts.map((f) => [f.data.data, f.epoch, f.ownerInstance])).toEqual([['fresh', second.epoch, b.instanceId]]);
	});

	it('fences a cell topic on its base topic lease, in one ordered stream with the base frames', async () => {
		const base = SMOOTH_TOPIC_PREFIX + 'arena';
		const cell = CELL_TOPIC_PREFIX + 'arena#0,-1';
		const { epoch } = await a.acquireOwner(base);
		a.relayBroadcast(base, 'event', { n: 0 }, undefined, 0, epoch);
		a.relayBroadcast(cell, 'update', { n: 1 }, undefined, 1, epoch);
		a.relayBroadcast(base, 'remove', { n: 2 }, undefined, 2, epoch);
		a.relayBroadcast(cell, 'update', { n: 3 }, undefined, 3, epoch);
		await settle();
		expect(rb.broadcasts.map((f) => [f.wireTopic, f.seq])).toEqual([[base, 0], [cell, 1], [base, 2], [cell, 3]]);
		// Another instance cannot fence on the cell topic while the base lease is held.
		expect(await b.acquireOwner(cell)).toBeNull();
		expect(await b.currentOwner(cell)).toBe(a.instanceId);
	});

	it('maps a cell topic whose name contains # to the base topic of that name', async () => {
		const { epoch } = await a.acquireOwner(SMOOTH_TOPIC_PREFIX + 'team#red');
		a.relayBroadcast(CELL_TOPIC_PREFIX + 'team#red#4,4', 'update', { n: 1 }, undefined, 0, epoch);
		await settle();
		expect(rb.broadcasts.map((f) => f.wireTopic)).toEqual([CELL_TOPIC_PREFIX + 'team#red#4,4']);
		expect(await b.currentOwner(CELL_TOPIC_PREFIX + 'team#red#4,4')).toBe(a.instanceId);
	});

	it('sends the frames of one turn for one tenure as one script call, in call order', async () => {
		const { epoch } = await a.acquireOwner('__smooth:room:batch');
		const fenced = countFencedPublishes(client);
		for (let seq = 0; seq < 5; seq++) a.relayBroadcast('__smooth:room:batch', 'update', { seq }, undefined, seq, epoch);
		a.relayAck('__smooth:room:batch', 'p', b.instanceId, { id: 1 }, epoch);
		await settle();
		expect(fenced()).toBe(1);
		expect(rb.broadcasts.map((f) => f.seq)).toEqual([0, 1, 2, 3, 4]);
		expect(rb.acks).toHaveLength(1);
	});

	it('splits a large burst into consecutive script calls without reordering it', async () => {
		const { epoch } = await a.acquireOwner('__smooth:room:burst');
		const fenced = countFencedPublishes(client);
		for (let seq = 0; seq < 2500; seq++) a.relayBroadcast('__smooth:room:burst', 'update', { seq }, undefined, seq, epoch);
		await settle();
		expect(fenced()).toBe(3); // 1024 + 1024 + 452
		expect(rb.broadcasts.map((f) => f.seq)).toEqual(Array.from({ length: 2500 }, (_, i) => i));
	});

	it('splits a burst at the byte bound', async () => {
		const { epoch } = await a.acquireOwner('__smooth:room:bytes');
		const fenced = countFencedPublishes(client);
		const blob = 'x'.repeat(200 * 1024);
		for (let seq = 0; seq < 5; seq++) a.relayBroadcast('__smooth:room:bytes', 'update', { blob }, undefined, seq, epoch);
		await settle();
		expect(fenced()).toBe(3);
		expect(rb.broadcasts.map((f) => f.seq)).toEqual([0, 1, 2, 3, 4]);
	});

	it('counts the byte bound in UTF-8 bytes, not characters', async () => {
		const { epoch } = await a.acquireOwner('__smooth:room:utf8');
		const fenced = countFencedPublishes(client);
		const blob = String.fromCharCode(0xe9).repeat(150 * 1024); // 150 Ki characters, 300 KiB of UTF-8
		for (let seq = 0; seq < 3; seq++) a.relayBroadcast('__smooth:room:utf8', 'update', { blob }, undefined, seq, epoch);
		await settle();
		expect(fenced()).toBe(3);
		expect(rb.broadcasts.map((f) => f.seq)).toEqual([0, 1, 2]);
	});

	it('drops the oldest queued calls past the backlog bound while a call is stalled, and reports it once', async () => {
		const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
		const { epoch } = await a.acquireOwner('__smooth:room:backlog');
		const run = client.redis.eval.bind(client.redis);
		let release;
		const gate = new Promise((r) => { release = r; });
		let first = true;
		vi.spyOn(client.redis, 'eval').mockImplementation(async (script, ...args) => {
			if (script.includes('-- SMOOTH_PUBLISH_V1') && first) { first = false; await gate; }
			return run(script, ...args);
		});
		a.relayBroadcast('__smooth:room:backlog', 'update', {}, undefined, 0, epoch);
		await settle();
		// Each 300 KiB frame fills a call of its own: 66 calls queue behind the stalled one.
		const blob = 'x'.repeat(300 * 1024);
		for (let seq = 1; seq <= 66; seq++) a.relayBroadcast('__smooth:room:backlog', 'update', { blob }, undefined, seq, epoch);
		release();
		for (let i = 0; i < 80; i++) await settle();
		const seqs = rb.broadcasts.map((f) => f.seq);
		expect(seqs[0]).toBe(0);
		expect(seqs.slice(1)).toEqual(Array.from({ length: 64 }, (_, i) => i + 3)); // 1 and 2 dropped
		expect(warn).toHaveBeenCalledOnce();
		registeredRecord(warn.mock.calls[0][0], EXTENSIONS_ERROR_IDS.SMOOTH_RELAY_BACKLOG);
	});

	it('keeps separate tenures in separate script calls', async () => {
		const one = await a.acquireOwner('__smooth:room:one');
		const two = await a.acquireOwner('__smooth:room:two');
		const fenced = countFencedPublishes(client);
		a.relayBroadcast('__smooth:room:one', 'update', {}, undefined, 0, one.epoch);
		a.relayBroadcast('__smooth:room:two', 'update', {}, undefined, 0, two.epoch);
		a.relayBroadcast('__smooth:room:one', 'update', {}, undefined, 1, one.epoch);
		await settle();
		expect(fenced()).toBe(2);
		expect(rb.broadcasts.map((f) => [f.wireTopic, f.seq])).toEqual([['__smooth:room:one', 0], ['__smooth:room:one', 1], ['__smooth:room:two', 0]]);
	});

	it('drops frames still queued when the coordinator is destroyed', async () => {
		const { epoch } = await a.acquireOwner('__smooth:room:1');
		a.relayBroadcast('__smooth:room:1', 'update', {}, undefined, 0, epoch);
		a.destroy();
		await settle();
		expect(rb.broadcasts).toEqual([]);
	});

	it('throws an encoding error to the caller and sends nothing', async () => {
		const { epoch } = await a.acquireOwner('__smooth:room:1');
		const circular = {};
		circular.self = circular;
		expect(() => a.relayBroadcast('__smooth:room:1', 'update', circular, undefined, 0, epoch)).toThrow(TypeError);
		await settle();
		expect(rb.broadcasts).toEqual([]);
	});

	it('refuses output without an epoch and reports the outdated caller once', async () => {
		const error = vi.spyOn(console, 'error').mockImplementation(() => {});
		const { epoch } = await a.acquireOwner('__smooth:room:1');
		a.relayBroadcast('__smooth:room:1', 'update', {}, undefined, 0);
		a.relayAck('__smooth:room:1', 'p', b.instanceId, {});
		a.sendSyncReply('__smooth:room:1', 'corr', b.instanceId, {});
		expect(await a.renewOwner('__smooth:room:1')).toBeNull();
		expect(await a.releaseOwner('__smooth:room:1')).toBe(false);
		await a.writeSnapshot('__smooth:room:1', []);
		await settle();
		expect(rb.broadcasts).toEqual([]);
		expect(rb.acks).toEqual([]);
		expect(rb.syncReplies).toEqual([]);
		expect(error).toHaveBeenCalledOnce();
		const record = registeredRecord(error.mock.calls[0][0], EXTENSIONS_ERROR_IDS.SMOOTH_EPOCH_MISSING);
		expect(record.attributes).toEqual({ method: 'relayBroadcast' });
		// The epoch-less calls changed nothing: the tenure is still live and A's.
		expect(await a.renewOwner('__smooth:room:1', epoch)).toEqual({ epoch, leaseMs: 9800 });
	});
});

describe('createSmoothCluster ownership lease', () => {
	let client;
	let a;
	let b;

	beforeEach(() => {
		client = mockRedisClient('smoothlease:');
		a = createSmoothCluster(client);
		b = createSmoothCluster(client);
	});
	afterEach(() => {
		a.destroy();
		b.destroy();
	});

	it('grants one instance a canonical epoch and denies the other', async () => {
		const grant = await a.acquireOwner('__smooth:room:1');
		expect(grant).toEqual({ epoch: expect.stringMatching(/^[1-9][0-9]*$/), leaseMs: 9800 });
		expect(await b.acquireOwner('__smooth:room:1')).toBeNull();
	});

	it('keeps the epoch when the holder acquires its live tenure again', async () => {
		const first = await a.acquireOwner('__smooth:room:1');
		await nextMillisecond();
		const again = await a.acquireOwner('__smooth:room:1');
		expect(again.epoch).toBe(first.epoch);
		expect(again.leaseMs).toBeLessThanOrEqual(first.leaseMs);
	});

	it('guarantees 98% of leaseMs and the whole of a small one', async () => {
		const c = createSmoothCluster(client, { leaseMs: 1000 });
		const d = createSmoothCluster(client, { leaseMs: 40 });
		// Read both stored TTLs at the instant of the grants.
		setRuntimeEnv({ clock: { wallEpoch: () => 1000, monotonic: () => 0 } });
		try {
			expect((await c.acquireOwner('__smooth:room:c')).leaseMs).toBe(980);
			expect((await d.acquireOwner('__smooth:room:d')).leaseMs).toBe(40);
			const ttl = await client.redis.pttl(client.key('smooth:lease:{__smooth:room:c}'));
			expect(ttl).toBe(1000);
			expect(await client.redis.pttl(client.key('smooth:lease:{__smooth:room:d}'))).toBe(40);
		} finally {
			resetRuntimeEnv();
			c.destroy();
			d.destroy();
		}
	});

	it('mints a greater epoch for every new tenure, including a reacquisition by the same instance', async () => {
		const T = '__smooth:room:epochs';
		const seen = [];
		for (const owner of [a, a, b, a]) {
			const grant = await owner.acquireOwner(T);
			seen.push(grant.epoch);
			expect(await owner.releaseOwner(T, grant.epoch)).toBe(true);
		}
		for (let i = 1; i < seen.length; i++) expect(epochOrder(seen[i], seen[i - 1])).toBeGreaterThan(0);
	});

	it('mints a greater epoch after the counter key is lost', async () => {
		const T = '__smooth:room:lost';
		const first = await a.acquireOwner(T);
		await a.releaseOwner(T, first.epoch);
		await client.redis.del(client.key('smooth:epoch:{' + T + '}'));
		await nextMillisecond();
		const second = await b.acquireOwner(T);
		expect(epochOrder(second.epoch, first.epoch)).toBeGreaterThan(0);
	});

	it('continues from a counter that is ahead of the server clock', async () => {
		const T = '__smooth:room:ahead';
		// 5e15 microseconds is in the 22nd century, ahead of any server clock.
		await client.redis.set(client.key('smooth:epoch:{' + T + '}'), '5000000000000000');
		expect((await a.acquireOwner(T)).epoch).toBe('5000000000000001');
	});

	it('refuses to mint past the exact integer range', async () => {
		const T = '__smooth:room:exhausted';
		await client.redis.set(client.key('smooth:epoch:{' + T + '}'), String(Number.MAX_SAFE_INTEGER));
		await expect(a.acquireOwner(T)).rejects.toThrow(/SMOOTH_EPOCH_EXHAUSTED/);
		expect(await a.currentOwner(T)).toBeNull();
	});

	it('mints a greater epoch when the lease expires, and the expired tenure cannot renew', async () => {
		const quick = createSmoothCluster(client, { leaseMs: 5 });
		let serverTime = 1000;
		// Advance Redis past expiry while the coordinator still considers the lease live.
		setRuntimeEnv({ clock: { wallEpoch: () => serverTime, monotonic: () => 0 } });
		try {
			const T = '__smooth:room:expiry';
			const first = await quick.acquireOwner(T);
			serverTime += 6;
			expect(await quick.renewOwner(T, first.epoch)).toBeNull();
			const second = await b.acquireOwner(T);
			expect(epochOrder(second.epoch, first.epoch)).toBeGreaterThan(0);
		} finally {
			resetRuntimeEnv();
			quick.destroy();
		}
	});

	it('renews only the named live tenure of this instance, and never acquires through a renewal', async () => {
		const { epoch } = await a.acquireOwner('__smooth:room:1');
		expect(await a.renewOwner('__smooth:room:1', epoch)).toEqual({ epoch, leaseMs: 9800 });
		expect(await b.renewOwner('__smooth:room:1', epoch)).toBeNull(); // same epoch, other instance
		expect(await a.renewOwner('__smooth:room:1', '1')).toBeNull();    // another tenure
		expect(await b.renewOwner('__smooth:room:2', '1')).toBeNull();    // free lease: not created
		expect(await b.currentOwner('__smooth:room:2')).toBeNull();
	});

	it('releases only the named tenure of this instance', async () => {
		const first = await a.acquireOwner('__smooth:room:1');
		expect(await b.releaseOwner('__smooth:room:1', first.epoch)).toBe(false);
		expect(await a.releaseOwner('__smooth:room:1', '1')).toBe(false);
		expect(await b.acquireOwner('__smooth:room:1')).toBeNull();
		expect(await a.releaseOwner('__smooth:room:1', first.epoch)).toBe(true);
		expect(await a.currentOwner('__smooth:room:1')).toBeNull();
		const second = await b.acquireOwner('__smooth:room:1');
		// A late release of the first tenure must not free the second.
		expect(await a.releaseOwner('__smooth:room:1', first.epoch)).toBe(false);
		expect(await a.currentOwner('__smooth:room:1')).toBe(b.instanceId);
		expect(await b.renewOwner('__smooth:room:1', second.epoch)).toEqual(second);
	});

	it('currentOwner reports the holder instance id', async () => {
		expect(await a.currentOwner('__smooth:room:1')).toBeNull();
		await a.acquireOwner('__smooth:room:1');
		expect(await a.currentOwner('__smooth:room:1')).toBe(a.instanceId);
		expect(await b.currentOwner('__smooth:room:1')).toBe(a.instanceId);
	});

	it('leases are per-topic (one instance can own different topics independently)', async () => {
		expect(await a.acquireOwner('__smooth:room:1')).not.toBeNull();
		expect(await b.acquireOwner('__smooth:room:2')).not.toBeNull();
		expect(await b.acquireOwner('__smooth:room:1')).toBeNull();
	});

	it('a destroyed coordinator declines to own or report', async () => {
		a.destroy();
		expect(await a.acquireOwner('__smooth:room:1')).toBeNull();
		expect(await a.renewOwner('__smooth:room:1', '1')).toBeNull();
		expect(await a.releaseOwner('__smooth:room:1', '1')).toBe(false);
		expect(await a.currentOwner('__smooth:room:1')).toBeNull();
	});

	it('hands back a tenure granted while the coordinator was being destroyed', async () => {
		const pending = a.acquireOwner('__smooth:room:1');
		a.destroy();
		expect(await pending).toBeNull();
		await settle();
		expect(await b.acquireOwner('__smooth:room:1')).not.toBeNull();
	});
});

describe('createSmoothCluster tenure tracking', () => {
	// One virtual clock drives both the coordinator's tenure deadlines and the
	// Redis double's key expiry, the way real time drives both in production.
	let clock;
	let client;
	let a;
	let b;
	let ra;
	let rb;
	const T = '__smooth:room:tenure';
	const leaseKey = () => client.key('smooth:lease:{' + T + '}');

	beforeEach(() => {
		let t = 1_000_000;
		const base = Date.now();
		setRuntimeEnv({ clock: { monotonic: () => t, wallEpoch: () => base + t, now: () => base + t } });
		clock = { advance(ms) { t += ms; } };
		client = mockRedisClient('smoothtenure:');
		a = createSmoothCluster(client);
		b = createSmoothCluster(client);
		ra = recorder();
		rb = recorder();
		a.onMessage(ra.handlers);
		b.onMessage(rb.handlers);
	});
	afterEach(() => {
		a.destroy();
		b.destroy();
		vi.restoreAllMocks();
		resetRuntimeEnv();
	});

	it('continues a held tenure with the time left on the lease, without extending it', async () => {
		const first = await a.acquireOwner(T);
		clock.advance(4000);
		const again = await a.acquireOwner(T);
		expect(again).toEqual({ epoch: first.epoch, leaseMs: 6000 - Math.floor(6000 / 50) });
		expect(await client.redis.pttl(leaseKey())).toBe(6000);
		expect(await a.renewOwner(T, first.epoch)).toEqual({ epoch: first.epoch, leaseMs: 9800 });
		expect(await client.redis.pttl(leaseKey())).toBe(10000);
	});

	it('continues only its own live lease when the caller names the held epoch', async () => {
		const first = await a.acquireOwner(T, null);
		clock.advance(9000); // still inside the caller's 9800 ms guarantee
		expect(await a.acquireOwner(T, first.epoch)).toEqual({ epoch: first.epoch, leaseMs: 980 });
		expect(await client.redis.pttl(leaseKey())).toBe(1000);
		expect(await b.acquireOwner(T, first.epoch)).toBeNull();
		expect(await a.renewOwner(T, first.epoch)).toEqual({ epoch: first.epoch, leaseMs: 9800 });
	});

	it('replaces its live lease when the caller has no local tenure or names a different one', async () => {
		const first = await a.acquireOwner(T, null);
		clock.advance(1000);
		const second = await a.acquireOwner(T, null);
		expect(epochOrder(second.epoch, first.epoch)).toBeGreaterThan(0);
		expect(second.leaseMs).toBe(9800);
		const third = await a.acquireOwner(T, first.epoch);
		expect(epochOrder(third.epoch, second.epoch)).toBeGreaterThan(0);
		expect(await a.renewOwner(T, second.epoch)).toBeNull();
		expect(await a.renewOwner(T, third.epoch)).toEqual({ epoch: third.epoch, leaseMs: 9800 });
	});

	it('preserves a newer renewal when a continuing acquisition reports less time', async () => {
		const first = await a.acquireOwner(T, null);
		clock.advance(1000);
		const run = client.redis.eval.bind(client.redis);
		let deliver;
		const delayed = new Promise((resolve) => { deliver = resolve; });
		vi.spyOn(client.redis, 'eval').mockImplementationOnce(async (...args) => {
			const reply = await run(...args);
			await delayed;
			return reply;
		});
		const pending = a.acquireOwner(T, first.epoch);
		clock.advance(1000);
		expect(await a.renewOwner(T, first.epoch)).toEqual({ epoch: first.epoch, leaseMs: 9800 });
		deliver();
		expect(await pending).toEqual({ epoch: first.epoch, leaseMs: 8820 });
		clock.advance(9000);
		expect(await a.renewOwner(T, first.epoch)).toEqual({ epoch: first.epoch, leaseMs: 9800 });
	});

	it('does not re-adopt a named lease released while its reply was in flight', async () => {
		const first = await a.acquireOwner(T, null);
		const run = client.redis.eval.bind(client.redis);
		let deliver;
		const delayed = new Promise((resolve) => { deliver = resolve; });
		vi.spyOn(client.redis, 'eval').mockImplementationOnce(async (...args) => {
			const reply = await run(...args);
			await delayed;
			return reply;
		});
		const pending = a.acquireOwner(T, first.epoch);
		expect(await a.releaseOwner(T, first.epoch)).toBe(true);
		deliver();
		expect(await pending).toBeNull();
		expect(await b.acquireOwner(T, null)).not.toBeNull();
	});

	it('does not overwrite a newer tenure when an earlier acquisition returns late', async () => {
		const first = await a.acquireOwner(T, null);
		const run = client.redis.eval.bind(client.redis);
		let deliver;
		const delayed = new Promise((resolve) => { deliver = resolve; });
		vi.spyOn(client.redis, 'eval').mockImplementationOnce(async (...args) => {
			const reply = await run(...args);
			await delayed;
			return reply;
		});
		const pending = a.acquireOwner(T, first.epoch);
		const next = await a.acquireOwner(T, null);
		deliver();
		expect(await pending).toBeNull();
		expect(await a.renewOwner(T, next.epoch)).toEqual({ epoch: next.epoch, leaseMs: 9800 });
	});

	it('gives a new, greater epoch to an acquisition after the held tenure ran out, replacing this instance\'s live lease', async () => {
		const first = await a.acquireOwner(T);
		clock.advance(9000); // past the tenure (9800 ms less the 1000 ms margin), inside the 10000 ms lease
		expect(await client.redis.pttl(leaseKey())).toBe(1000);
		const second = await a.acquireOwner(T);
		expect(epochOrder(second.epoch, first.epoch)).toBeGreaterThan(0);
		expect(second.leaseMs).toBe(9800);
		// The replaced tenure can neither renew nor publish.
		expect(await a.renewOwner(T, first.epoch)).toBeNull();
		a.relayBroadcast(T, 'update', { v: 'old' }, undefined, 0, first.epoch);
		a.relayBroadcast(T, 'update', { v: 'new' }, undefined, 0, second.epoch);
		await settle();
		expect(rb.broadcasts.map((f) => [f.data.v, f.epoch])).toEqual([['new', second.epoch]]);
	});

	it('does not let refused re-acquisitions keep a lease alive', async () => {
		const first = await a.acquireOwner(T);
		// A caller that demoted locally refuses the equal epoch while its syncs keep acquiring.
		for (let i = 0; i < 8; i++) {
			clock.advance(1000);
			expect((await a.acquireOwner(T)).epoch).toBe(first.epoch);
		}
		expect(await client.redis.pttl(leaseKey())).toBe(2000); // never extended
		clock.advance(1000); // past the tenure
		expect((await a.acquireOwner(T)).epoch).not.toBe(first.epoch);
	});

	it('gives a new epoch after a renewal failed at Redis', async () => {
		const error = vi.spyOn(console, 'error').mockImplementation(() => {});
		const first = await a.acquireOwner(T);
		vi.spyOn(client.redis, 'eval').mockRejectedValueOnce(new Error('LOADING Redis is loading the dataset in memory'));
		await expect(a.renewOwner(T, first.epoch)).rejects.toThrow(/LOADING/);
		const second = await a.acquireOwner(T);
		expect(epochOrder(second.epoch, first.epoch)).toBeGreaterThan(0);
		expect(error).toHaveBeenCalledOnce();
	});

	it('gives a new epoch after a renewal found the lease gone', async () => {
		const first = await a.acquireOwner(T);
		await client.redis.del(leaseKey());
		expect(await a.renewOwner(T, first.epoch)).toBeNull();
		const second = await a.acquireOwner(T);
		expect(epochOrder(second.epoch, first.epoch)).toBeGreaterThan(0);
	});

	it('hands back a renewal whose reply arrives after the tenure ran out', async () => {
		const first = await a.acquireOwner(T);
		const run = client.redis.eval.bind(client.redis);
		vi.spyOn(client.redis, 'eval').mockImplementationOnce(async (...args) => {
			const reply = await run(...args);
			clock.advance(9000); // the reply comes back late
			return reply;
		});
		expect(await a.renewOwner(T, first.epoch)).toBeNull();
		await settle();
		expect(await a.currentOwner(T)).toBeNull();
		expect(await b.acquireOwner(T)).not.toBeNull();
	});

	it('hands back a continuing acquisition whose reply arrives after the tenure ran out', async () => {
		const first = await a.acquireOwner(T);
		clock.advance(8000);
		const run = client.redis.eval.bind(client.redis);
		vi.spyOn(client.redis, 'eval').mockImplementationOnce(async (...args) => {
			const reply = await run(...args);
			clock.advance(1000);
			return reply;
		});
		expect(await a.acquireOwner(T)).toBeNull();
		await settle();
		expect(await a.currentOwner(T)).toBeNull();
		const next = await a.acquireOwner(T);
		expect(epochOrder(next.epoch, first.epoch)).toBeGreaterThan(0);
	});

	it('hands back a new tenure whose grant comes back after the caller would discard it', async () => {
		const run = client.redis.eval.bind(client.redis);
		vi.spyOn(client.redis, 'eval').mockImplementationOnce(async (...args) => {
			clock.advance(9500); // queued: the script runs late
			return run(...args);
		});
		expect(await a.acquireOwner(T)).toBeNull();
		await settle();
		expect(await a.currentOwner(T)).toBeNull();
		expect(await b.acquireOwner(T)).not.toBeNull();
	});

	it('hands back a continuing tenure whose late grant the caller would discard, even inside the held deadline', async () => {
		const first = await a.acquireOwner(T);
		clock.advance(500);
		const run = client.redis.eval.bind(client.redis);
		vi.spyOn(client.redis, 'eval').mockImplementationOnce(async (...args) => {
			clock.advance(5100); // the script runs at 5600 ms with 4400 ms left; the caller's deadline is 500 + 4312
			return run(...args);
		});
		expect(await a.acquireOwner(T)).toBeNull();
		await settle();
		const next = await a.acquireOwner(T);
		expect(epochOrder(next.epoch, first.epoch)).toBeGreaterThan(0);
	});

	it('writes back an epoch counter lost during the tenure when it renews', async () => {
		const { epoch } = await a.acquireOwner(T);
		const counter = client.key('smooth:epoch:{' + T + '}');
		await client.redis.del(counter);
		expect(await a.renewOwner(T, epoch)).toEqual({ epoch, leaseMs: 9800 });
		expect(await client.redis.get(counter)).toBe(epoch);
	});

	it('refuses to renew a tenure it no longer holds and releases its lease', async () => {
		const first = await a.acquireOwner(T);
		clock.advance(9000);
		expect(await a.renewOwner(T, first.epoch)).toBeNull();
		await settle();
		expect(await b.acquireOwner(T)).not.toBeNull();
	});

	it('fences frames and snapshots from the same instance\'s earlier tenure', async () => {
		const first = await a.acquireOwner(T);
		await a.releaseOwner(T, first.epoch);
		const second = await a.acquireOwner(T);
		expect(epochOrder(second.epoch, first.epoch)).toBeGreaterThan(0);
		a.relayBroadcast(T, 'update', { v: 'old' }, undefined, 7, first.epoch);
		a.relayBroadcast(T, 'update', { v: 'new' }, undefined, 0, second.epoch);
		await a.writeSnapshot(T, [{ key: 'p', state: 'new' }], second.epoch);
		await a.writeSnapshot(T, [{ key: 'p', state: 'old' }], first.epoch);
		await settle();
		expect(rb.broadcasts.map((f) => f.data.v)).toEqual(['new']);
		expect(await b.readSnapshot(T)).toEqual([{ key: 'p', state: 'new' }]);
	});

	it('reports a failing lease once per streak and again after a success', async () => {
		const error = vi.spyOn(console, 'error').mockImplementation(() => {});
		const script = vi.spyOn(client.redis, 'eval');
		script.mockRejectedValueOnce(new Error('NOPERM this user has no permissions to run the \'time\' command'));
		script.mockRejectedValueOnce(new Error('NOPERM this user has no permissions to run the \'time\' command'));
		await expect(a.acquireOwner(T)).rejects.toThrow(/NOPERM/);
		await expect(a.acquireOwner(T)).rejects.toThrow(/NOPERM/);
		expect(error).toHaveBeenCalledOnce();
		const record = registeredRecord(error.mock.calls[0][0], EXTENSIONS_ERROR_IDS.SMOOTH_LEASE_FAILED);
		expect(record.attributes.method).toBe('acquireOwner');
		expect(await a.acquireOwner(T)).not.toBeNull();
		script.mockRejectedValueOnce(new Error('NOPERM again'));
		await expect(a.acquireOwner('__smooth:room:other')).rejects.toThrow(/NOPERM/);
		expect(error).toHaveBeenCalledTimes(2);
	});

	it('sends a topic\'s next script call only after the previous one settled', async () => {
		const { epoch } = await a.acquireOwner(T);
		const run = client.redis.eval.bind(client.redis);
		let release;
		const gate = new Promise((r) => { release = r; });
		const calls = [];
		vi.spyOn(client.redis, 'eval').mockImplementation(async (script, ...args) => {
			if (!script.includes('-- SMOOTH_PUBLISH_V1')) return run(script, ...args);
			calls.push(args.slice(4).map((f) => JSON.parse(f).s)); // numKeys, key, expected, channel, frames...
			if (calls.length === 1) await gate;
			return run(script, ...args);
		});
		a.relayBroadcast(T, 'update', {}, undefined, 0, epoch);
		await settle();
		// Frames from several turns queue behind the call in flight...
		for (let seq = 1; seq <= 3; seq++) {
			a.relayBroadcast(T, 'update', {}, undefined, seq, epoch);
			await settle();
		}
		expect(calls).toEqual([[0]]);
		release();
		await settle();
		// ...and go out together in the next one.
		expect(calls).toEqual([[0], [1, 2, 3]]);
		expect(rb.broadcasts.map((f) => f.seq)).toEqual([0, 1, 2, 3]);
	});
});

describe('createSmoothCluster key prefix on a cluster', () => {
	function clusterClient(prefix) {
		const client = mockRedisClient(prefix);
		client.redis.nodes = () => [client.redis];
		return client;
	}

	it('refuses a prefix with an unmatched brace, which would split a topic\'s keys across slots', () => {
		expect(() => createSmoothCluster(clusterClient('app{'))).toThrow(/unmatched "\{"/);
	});

	it('accepts a prefix without braces or with a complete tag', () => {
		for (const prefix of ['app:', '{app}:']) {
			const c = createSmoothCluster(clusterClient(prefix));
			expect(c.ownershipVersion).toBe(1);
			c.destroy();
		}
	});
});

describe('createSmoothCluster snapshot (warm handoff)', () => {
	let client;
	let a;
	let b;

	beforeEach(() => {
		client = mockRedisClient('smoothsnap:');
		a = createSmoothCluster(client);
		b = createSmoothCluster(client);
	});
	afterEach(() => {
		a.destroy();
		b.destroy();
	});

	it('round-trips a catalog payload from the writing owner to a reader', async () => {
		const catalog = [
			{ key: 'player-1', state: { x: 3, y: 7, hp: 90 } },
			{ key: 'player-2', state: { x: -1, y: 0, hp: 100 } }
		];
		const { epoch } = await a.acquireOwner('__smooth:room:1');
		await a.writeSnapshot('__smooth:room:1', catalog, epoch);
		// A different coordinator (the would-be new owner) reads it back verbatim.
		expect(await b.readSnapshot('__smooth:room:1')).toEqual(catalog);
	});

	it('readSnapshot returns null for a topic that was never written', async () => {
		expect(await a.readSnapshot('__smooth:room:absent')).toBeNull();
	});

	it('writes nothing for an epoch that holds no live lease', async () => {
		await a.writeSnapshot('__smooth:room:1', [{ key: 'p', state: 1 }], '12345');
		expect(await b.readSnapshot('__smooth:room:1')).toBeNull();
	});

	it('a replaced owner cannot overwrite its successor\'s snapshot', async () => {
		const T = '__smooth:room:snapfence';
		const first = await a.acquireOwner(T);
		await a.writeSnapshot(T, [{ key: 'p', state: 1 }], first.epoch);
		await a.releaseOwner(T, first.epoch);
		const second = await b.acquireOwner(T);
		await b.writeSnapshot(T, [{ key: 'p', state: 2 }], second.epoch);
		await a.writeSnapshot(T, [{ key: 'p', state: 'stale' }], first.epoch);
		expect(await a.readSnapshot(T)).toEqual([{ key: 'p', state: 2 }]);
	});

	it('snapshots are per-topic and a later write replaces the earlier one', async () => {
		const one = await a.acquireOwner('__smooth:room:1');
		const two = await a.acquireOwner('__smooth:room:2');
		await a.writeSnapshot('__smooth:room:1', [{ key: 'p', state: { v: 1 } }], one.epoch);
		await a.writeSnapshot('__smooth:room:2', [{ key: 'p', state: { v: 2 } }], two.epoch);
		await a.writeSnapshot('__smooth:room:1', [{ key: 'p', state: { v: 3 } }], one.epoch); // overwrite room:1
		expect(await b.readSnapshot('__smooth:room:1')).toEqual([{ key: 'p', state: { v: 3 } }]);
		expect(await b.readSnapshot('__smooth:room:2')).toEqual([{ key: 'p', state: { v: 2 } }]);
	});

	it('a destroyed coordinator neither writes nor reads', async () => {
		const { epoch } = await a.acquireOwner('__smooth:room:1');
		await a.writeSnapshot('__smooth:room:1', [{ key: 'p', state: { v: 1 } }], epoch);
		a.destroy();
		// A destroyed write is a no-op (does not throw, does not change the value).
		await a.writeSnapshot('__smooth:room:1', [{ key: 'p', state: { v: 999 } }], epoch);
		expect(await a.readSnapshot('__smooth:room:1')).toBeNull(); // destroyed read -> null
		expect(await b.readSnapshot('__smooth:room:1')).toEqual([{ key: 'p', state: { v: 1 } }]); // unchanged
	});

	it('an open circuit breaker skips the write and read (the warm handoff degrades, not the authority)', async () => {
		const open = { guard() { throw new Error('breaker open'); } };
		const guarded = createSmoothCluster(client, { breaker: open });
		try {
			// A control coordinator seeds a value the guarded one must neither clobber nor read.
			const control = await a.acquireOwner('__smooth:room:1');
			await a.writeSnapshot('__smooth:room:1', [{ key: 'p', state: { v: 1 } }], control.epoch);
			await a.releaseOwner('__smooth:room:1', control.epoch);
			const { epoch } = await guarded.acquireOwner('__smooth:room:1');
			await guarded.writeSnapshot('__smooth:room:1', [{ key: 'p', state: { v: 2 } }], epoch); // skipped
			expect(await guarded.readSnapshot('__smooth:room:1')).toBeNull(); // read skipped -> null
			expect(await a.readSnapshot('__smooth:room:1')).toEqual([{ key: 'p', state: { v: 1 } }]); // write was skipped
		} finally {
			guarded.destroy();
		}
	});
});

describe('createSmoothCluster degraded relay owner', () => {
	// A cluster whose slot map cannot be read (a reshard in flight, CLUSTERDOWN)
	// leaves the relay channel owner unresolved; unfenced publishes pin to one
	// master to keep their order, and that fallback is reported once.
	it('pins to a fallback master and reports it once', async () => {
		const client = mockRedisClient('smooth-degraded:');
		client.redis.nodes = () => [client.redis];
		client.redis.cluster = async () => { throw new Error('CLUSTERDOWN The cluster is down'); };
		const a = createSmoothCluster(client);
		const b = createSmoothCluster(client);
		const ra = recorder();
		const rb = recorder();
		a.onMessage(ra.handlers);
		b.onMessage(rb.handlers);
		const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
		try {
			a.relayCommand('__smooth:room:1', 'player-1', a.instanceId, [{ id: 1 }]);
			await settle();
			a.relayCommand('__smooth:room:1', 'player-1', a.instanceId, [{ id: 2 }]);
			await settle();
			expect(rb.commands.map((c) => c.batch[0].id)).toEqual([1, 2]);
			expect(warn).toHaveBeenCalledOnce();
			const record = registeredRecord(warn.mock.calls[0][0], EXTENSIONS_ERROR_IDS.SMOOTH_OWNER_FALLBACK);
			expect(record.attributes).toBeNull();
		} finally {
			warn.mockRestore();
			a.destroy?.();
			b.destroy?.();
		}
	});

	it('revalidates pubTarget when the pinned master is demoted or a topology event fires', async () => {
		const client = mockRedisClient('smooth-demote:');
		const master1 = client.redis.duplicate();
		const master2 = client.redis.duplicate();
		const published1 = [];
		const published2 = [];
		master1.publish = async (ch, msg) => { published1.push(msg); return 1; };
		master2.publish = async (ch, msg) => { published2.push(msg); return 1; };
		master1.cluster = async (cmd) => (cmd === 'MYID' ? 'm1' : []);
		master2.cluster = async (cmd) => (cmd === 'MYID' ? 'm2' : []);

		let activeMasters = [master1, master2];
		let ownerId = 'm1';
		client.redis.nodes = () => activeMasters;
		client.redis.cluster = async () => [[0, 16383, ['127.0.0.1', 6379, ownerId]]];

		const a = createSmoothCluster(client);
		try {
			a.relayCommand('__smooth:room:1', 'p1', a.instanceId, [{ id: 1 }]);
			await settle();
			expect(published1).toHaveLength(1);
			expect(published2).toHaveLength(0);

			// Demote master1 (PUBLISH would not reject, but master1 is no longer a master).
			ownerId = 'm2';
			activeMasters = [master2];
			a.relayCommand('__smooth:room:1', 'p1', a.instanceId, [{ id: 2 }]);
			await settle();
			expect(published2).toHaveLength(1);

			// Also test topology event invalidation while both masters remain listed.
			activeMasters = [master1, master2];
			ownerId = 'm1';
			client.redis._listeners.get('-node')?.();
			a.relayCommand('__smooth:room:1', 'p1', a.instanceId, [{ id: 3 }]);
			await settle();
			expect(published1).toHaveLength(2);
		} finally {
			a.destroy();
		}
	});

	it('drops oversized outbound publish and publishFenced envelopes before reaching Redis and releases breaker probes', async () => {
		const { createCircuitBreaker } = await import('../../src/shared/breaker.js');
		const client = mockRedisClient('smooth-oversize:');
		const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 0, probeConcurrency: 1 });
		const pubSpy = vi.spyOn(client.redis, 'publish');
		const evalSpy = vi.spyOn(client.redis, 'eval');
		const a = createSmoothCluster(client, { maxEnvelopeBytes: 256, breaker });
		try {
			const { epoch } = await a.acquireOwner('__smooth:room:1');
			evalSpy.mockClear();
			pubSpy.mockClear();
			// Trip and move breaker into probing so an unreleased admission would block future calls.
			breaker.failure(new Error('trip'));
			await new Promise((r) => setTimeout(r, 10));
			expect(breaker.state).toBe('probing');
			const huge = 'x'.repeat(512);
			a.relayCommand('__smooth:room:1', 'p1', a.instanceId, [{ data: huge }]);
			a.relayBroadcast('__smooth:room:1', 'ev', { data: huge }, [], 1, epoch);
			await settle();
			expect(pubSpy).not.toHaveBeenCalled();
			expect(evalSpy).not.toHaveBeenCalled();
			// Probe slot must have been released so a normal command can still be admitted.
			expect(() => breaker.guard()).not.toThrow();
		} finally {
			a.destroy();
			breaker.destroy();
		}
	});

	it('bounds total fencedLanes queued bytes globally across many topics during an outage', async () => {
		const client = mockRedisClient('smooth-global-cap:');
		const a = createSmoothCluster(client);
		const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
		try {
			// Gate eval so in-flight fenced publishes stall while many topics queue.
			let releaseEval;
			const evalGate = new Promise((r) => { releaseEval = r; });
			const origEval = client.redis.eval.bind(client.redis);
			const origEvalsha = client.redis.evalsha.bind(client.redis);
			const { epoch } = await a.acquireOwner('__smooth:t0');
			let deliveredFrames = 0;
			const block = async (fn, ...args) => {
				await evalGate;
				const result = await fn(...args);
				deliveredFrames += Math.max(0, args.length - 5);
				return result;
			};
			client.redis.eval = (...args) => block(origEval, ...args);
			client.redis.evalsha = (...args) => block(origEvalsha, ...args);

			// Queue 40 topics x 3 x 400 KB (~48 MB > 32 MB global cap).
			const payload = 'a'.repeat(400 * 1024);
			for (let t = 0; t < 40; t++) {
				a.relayBroadcast('__smooth:t' + t, 'ev', payload, [], 1, epoch);
				a.relayBroadcast('__smooth:t' + t, 'ev', payload, [], 2, epoch);
				a.relayBroadcast('__smooth:t' + t, 'ev', payload, [], 3, epoch);
			}
			// Backlog warning must have fired due to the 32 MB global cap (each topic only has 3 batches < 64).
			expect(warn).toHaveBeenCalledOnce();
			releaseEval();
			await settle();
			// 32 MiB / 400 KiB = ~81 frames fit globally (far below 120).
			expect(deliveredFrames).toBeLessThanOrEqual(82);
		} finally {
			warn.mockRestore();
			a.destroy();
		}
	});

	it('rejects leading "}" and empty topics on Cluster sharded rooms before tripping the circuit breaker', async () => {
		const { createCircuitBreaker } = await import('../../src/shared/breaker.js');
		const client = mockRedisClient('smooth-cluster-tag:');
		client.redis.nodes = () => [client.redis];
		const breaker = createCircuitBreaker({ failureThreshold: 1 });

		expect(() => createSmoothCluster(client, {
			roomTopics: ['}bad'],
			shardedRooms: 'publish'
		})).toThrow(TypeError);
		expect(() => createSmoothCluster(client, {
			roomTopics: ['}bad'],
			shardedRooms: 'receive'
		})).toThrow(TypeError);

		const a = createSmoothCluster(client, {
			roomTopics: ['__smooth:room:1'],
			shardedRooms: 'publish',
			breaker
		});
		const unpartitioned = createSmoothCluster(client, { breaker });
		try {
			expect(() => a.relayCommand('}bad', 'p1', a.instanceId, [{ id: 1 }])).toThrow(TypeError);
			expect(() => a.relayCommand('', 'p1', a.instanceId, [{ id: 1 }])).toThrow(TypeError);
			expect(() => a.relayBroadcast('}bad', 'ev', { x: 1 }, [], 1, '1')).toThrow(TypeError);
			await expect(unpartitioned.acquireOwner('}bad')).rejects.toThrow(TypeError);
			expect(breaker.failures).toBe(0);
			expect(breaker.state).toBe('healthy');
		} finally {
			a.destroy();
			unpartitioned.destroy();
			breaker.destroy();
		}
	});

	it('returns null from readSnapshot and no-ops writeSnapshot when snapKey throws, without tripping the breaker', async () => {
		const { createCircuitBreaker } = await import('../../src/shared/breaker.js');
		const client = mockRedisClient('smooth-snap-tag:');
		client.redis.nodes = () => [client.redis];
		const breaker = createCircuitBreaker({ failureThreshold: 1 });
		const getSpy = vi.spyOn(client.redis, 'get');
		const evalSpy = vi.spyOn(client.redis, 'eval');
		const a = createSmoothCluster(client, { breaker });
		try {
			expect(await a.readSnapshot('}bad')).toBeNull();
			expect(await a.readSnapshot('')).toBeNull();
			await expect(a.writeSnapshot('}bad', [{ key: 'k', state: {} }], '1')).resolves.toBeUndefined();
			await expect(a.writeSnapshot('', [{ key: 'k', state: {} }], '1')).resolves.toBeUndefined();
			expect(getSpy).not.toHaveBeenCalled();
			expect(evalSpy).not.toHaveBeenCalled();
			expect(breaker.failures).toBe(0);
			expect(breaker.state).toBe('healthy');
		} finally {
			a.destroy();
			breaker.destroy();
		}
	});

	it('reports unlisted roomTopics sync requests once per 60 s quiet streak without leaking the topic name', async () => {
		let clock = 10_000;
		let warn;
		let partitioned;
		let inboxOnly;
		let unpartitioned;
		try {
			setRuntimeEnv({ clock: { monotonic: () => clock } });
			warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
			const client = mockRedisClient('smooth-unlisted:');
			partitioned = createSmoothCluster(client, { roomTopics: ['__smooth:a'] });
			inboxOnly = createSmoothCluster(client, { roomTopics: [] });
			unpartitioned = createSmoothCluster(client);

			// Listed base topic, its cell topic, and invalid topic strings never report.
			partitioned.requestSync('__smooth:a', 'u1', partitioned.instanceId, 'c-listed-1');
			partitioned.requestSync('__smoothcell:a#0,0', 'u1', partitioned.instanceId, 'c-listed-2');
			partitioned.requestSync('', 'u1', partitioned.instanceId, 'c-invalid-1');
			partitioned.requestSync('__smooth:' + 'x'.repeat(260), 'u1', partitioned.instanceId, 'c-invalid-2');
			expect(warn).not.toHaveBeenCalled();

			// Unlisted non-sync operations never report.
			expect(await partitioned.acquireOwner('__smooth:unlisted-acq')).toBeNull();
			partitioned.relayCommand('__smooth:unlisted-cmd', 'u1', partitioned.instanceId, [{ id: 1 }]);
			partitioned.relayShoot('__smooth:unlisted-shoot', 'u1', partitioned.instanceId, { cmd: 1, reach: 10, rewindAge: 0 });
			partitioned.relayBroadcast('__smooth:unlisted-bc', 'update', {}, undefined, 1, '1');
			partitioned.relayAck('__smooth:unlisted-ack', 'u1', partitioned.instanceId, {}, '1');
			partitioned.relayLeave('__smooth:unlisted-leave', 'u1', partitioned.instanceId);
			expect(warn).not.toHaveBeenCalled();

			// Coordinator without roomTopics never reports.
			unpartitioned.requestSync('__smooth:a', 'u1', unpartitioned.instanceId, 'c-unpart-1');
			unpartitioned.requestSync('__smooth:b', 'u1', unpartitioned.instanceId, 'c-unpart-2');
			expect(warn).not.toHaveBeenCalled();

			// First unlisted sync request reports immediately without the topic name.
			partitioned.requestSync('__smooth:secret-board-b', 'u1', partitioned.instanceId, 'c-1');
			expect(warn).toHaveBeenCalledTimes(1);
			const firstLine = warn.mock.calls[0][0];
			expect(firstLine).not.toContain('secret-board-b');
			const first = registeredRecord(firstLine, EXTENSIONS_ERROR_IDS.SMOOTH_ROOM_UNLISTED);
			expect(first.attributes).toEqual({ requests: 1 });

			// Further unlisted requests within 60 s (including 59_999 ms boundary) are suppressed and extend the quiet window.
			clock += 30_000;
			partitioned.requestSync('__smooth:secret-board-c', 'u1', partitioned.instanceId, 'c-2');
			clock += 59_999;
			partitioned.requestSync('__smooth:secret-board-d', 'u1', partitioned.instanceId, 'c-3');
			expect(warn).toHaveBeenCalledTimes(1);

			// After 60_000 ms without an unlisted request, the next unlisted base or cell reports again.
			clock += 60_000;
			partitioned.requestSync('__smoothcell:secret-board-e#2,3', 'u1', partitioned.instanceId, 'c-4');
			expect(warn).toHaveBeenCalledTimes(2);
			const secondLine = warn.mock.calls[1][0];
			expect(secondLine).not.toContain('secret-board-e');
			const second = registeredRecord(secondLine, EXTENSIONS_ERROR_IDS.SMOOTH_ROOM_UNLISTED);
			expect(second.attributes).toEqual({ requests: 4 });

			// Empty roomTopics (inbox-only) also reports on sync requests.
			inboxOnly.requestSync('__smooth:any-board', 'u1', inboxOnly.instanceId, 'c-empty');
			expect(warn).toHaveBeenCalledTimes(3);
			expect(warn.mock.calls[2][0]).not.toContain('any-board');
			expect(registeredRecord(warn.mock.calls[2][0], EXTENSIONS_ERROR_IDS.SMOOTH_ROOM_UNLISTED).attributes).toEqual({ requests: 1 });

			// Destroyed coordinator never reports.
			partitioned.destroy();
			clock += 120_000;
			partitioned.requestSync('__smooth:after-destroy', 'u1', partitioned.instanceId, 'c-dead');
			expect(warn).toHaveBeenCalledTimes(3);
		} finally {
			warn?.mockRestore();
			partitioned?.destroy();
			inboxOnly?.destroy();
			unpartitioned?.destroy();
		}
	});

	it('invokes onRelayGap on SUBSCRIBER_RESTORED, never on initial subscribe or after destroy', async () => {
		const client = mockRedisClient('smooth-gap:');
		const subs = [];
		const origDuplicate = client.duplicate.bind(client);
		client.duplicate = (...args) => {
			const dup = origDuplicate(...args);
			subs.push(dup);
			return dup;
		};
		let gaps = 0;
		const coord = createSmoothCluster(client);
		try {
			coord.onMessage({ onRelayGap: () => { gaps++; } });
			await settle();
			expect(subs).toHaveLength(1);
			expect(gaps).toBe(0);

			// Guarded subscriber restore after a connection drop invokes onRelayGap.
			subs[0]._listeners.get(SUBSCRIBER_RESTORED)();
			expect(gaps).toBe(1);

			// Destroyed coordinator ignores any further restore signals.
			coord.destroy();
			subs[0]._listeners.get(SUBSCRIBER_RESTORED)();
			expect(gaps).toBe(1);
		} finally {
			coord.destroy();
		}
	});

	it('invokes onRelayGap once when a subscriber reopens after failed subscribe attempts', async () => {
		const client = mockRedisClient('smooth-gap-reopen:');
		let failRemaining = 2;
		const origDuplicate = client.duplicate.bind(client);
		client.duplicate = (...args) => {
			const dup = origDuplicate(...args);
			if (failRemaining > 0) {
				failRemaining--;
				dup.subscribe = () => Promise.reject(new Error('NOPERM transient'));
			}
			return dup;
		};
		const errSpy = vi.spyOn(console, 'error').mockImplementation(() => {});
		let gaps = 0;
		const coord = createSmoothCluster(client);
		try {
			coord.onMessage({ onRelayGap: () => { gaps++; } });
			await settle();
			expect(gaps).toBe(0);

			// Second attempt also fails: still no onRelayGap.
			coord.requestSync('__smooth:r1', 'u1', coord.instanceId, 'c1');
			await settle();
			expect(gaps).toBe(0);

			// Third attempt succeeds: subscriber recovered after a gap, notifies once.
			coord.requestSync('__smooth:r1', 'u1', coord.instanceId, 'c2');
			await settle();
			expect(gaps).toBe(1);

			// Further normal relays do not re-trigger onRelayGap.
			coord.requestSync('__smooth:r1', 'u1', coord.instanceId, 'c3');
			await settle();
			expect(gaps).toBe(1);
		} finally {
			errSpy.mockRestore();
			coord.destroy();
		}
	});

	describe('a subscriber that cannot subscribe', () => {
		/** @type {Array<{ cb: () => void, ms: number, cleared: boolean, held: boolean }>} */
		let pauses;
		let client, opened, reachable, errSpy;
		const coordinators = [];

		beforeEach(() => {
			pauses = [];
			opened = 0;
			reachable = false;
			errSpy = vi.spyOn(console, 'error').mockImplementation(() => {});
			setRuntimeEnv({ timers: {
				set: (cb, ms) => {
					const timer = { cb, ms, cleared: false, held: true, unref() { timer.held = false; } };
					pauses.push(timer);
					return timer;
				},
				clear: (timer) => { if (timer) timer.cleared = true; }
			} });
			client = mockRedisClient('smooth-reopen:');
			const duplicate = client.duplicate.bind(client);
			client.duplicate = (...args) => {
				const sub = duplicate(...args);
				const subscribe = sub.subscribe.bind(sub);
				opened++;
				sub.subscribe = async (...channels) => {
					if (!reachable) throw new Error('Connection is closed.');
					return subscribe(...channels);
				};
				return sub;
			};
		});
		afterEach(() => {
			for (const coord of coordinators.splice(0)) coord.destroy();
			resetRuntimeEnv();
			errSpy.mockRestore();
		});

		function make(options) {
			const coord = createSmoothCluster(client, options);
			coordinators.push(coord);
			return coord;
		}
		const waiting = () => pauses.filter((timer) => !timer.cleared);
		async function elapse() {
			const [timer] = waiting();
			timer.cleared = true;
			timer.cb();
			await settle();
		}

		it.each([
			['every room', undefined],
			['listed rooms', { roomTopics: ['__smooth:arena'] }]
		])('is opened again after growing pauses and receives without sending anything (%s)', async (_label, options) => {
			const seen = [];
			let gaps = 0;
			const listener = make(options);
			listener.onMessage({
				onBroadcast: (topic, event, data) => seen.push([topic, event, data]),
				onRelayGap: () => { gaps++; }
			});
			await settle();
			for (let attempt = 0; attempt < 5; attempt++) {
				expect(opened).toBe(attempt + 1);
				expect(waiting()).toHaveLength(1);
				await elapse();
			}
			expect(pauses.map((timer) => timer.ms)).toEqual([1000, 2000, 4000, 5000, 5000, 5000]);
			expect(pauses.every((timer) => !timer.held)).toBe(true);
			expect(gaps).toBe(0);

			reachable = true;
			await elapse();
			expect(opened).toBe(7);
			expect(waiting()).toEqual([]);
			expect(gaps).toBe(1);

			const owner = make(options);
			const { epoch } = await owner.acquireOwner('__smooth:arena');
			owner.relayBroadcast('__smooth:arena', 'update', { x: 1 }, '', 1, epoch);
			await settle();
			expect(seen).toEqual([['__smooth:arena', 'update', { x: 1 }]]);
		});

		it('is opened by a relay that comes first, which ends the pause', async () => {
			const listener = make();
			listener.onMessage({ onBroadcast() {} });
			await settle();
			const [pause] = waiting();
			reachable = true;
			listener.requestSync('__smooth:arena', 'u1', listener.instanceId, 'c1');
			await settle();
			expect(pause.cleared).toBe(true);
			expect(opened).toBe(2);
			expect(waiting()).toEqual([]);
		});

		it.each([
			['destroy()', (coord) => coord.destroy(), 1],
			['removing every handler', (coord) => coord.onMessage({}), 2]
		])('%s ends the retries', async (_label, stop, attempts) => {
			const listener = make();
			listener.onMessage({ onBroadcast() {} });
			await settle();
			const [pause] = waiting();
			stop(listener);
			await settle();
			expect(pause.cleared).toBe(true);
			expect(opened).toBe(attempts);
			expect(waiting()).toEqual([]);
		});

		it('is closed by destroy() while Redis is away', async () => {
			resetRuntimeEnv();
			const connections = [];
			client.duplicate = (options) => {
				const sub = new Redis({ host: '127.0.0.1', port: 1, ...options });
				connections.push(sub);
				return sub;
			};
			const onError = vi.fn();
			const listener = make({ onError, roomTopics: ['__smooth:arena'] });
			listener.onMessage({ onBroadcast() {} });
			const lease = listener.acquireOwner('__smooth:arena');
			const [sub] = connections;
			await new Promise((resolve) => sub.once('reconnecting', resolve));
			listener.destroy();
			await settle();
			expect(sub.status).toBe('end');
			expect(await lease).toBe(null);
			expect(connections).toHaveLength(1);
			expect(onError).not.toHaveBeenCalled();
		});

		it('is not retried after the client was shut down', async () => {
			make().onMessage({ onBroadcast() {} });
			await settle();
			client.duplicate = () => { throw new Error('client is shut down'); };
			client.redis.status = 'end';
			await elapse();
			expect(waiting()).toEqual([]);
		});

		it('is retried after a client refused one connection', async () => {
			const errors = [];
			const listener = make({ onError: (error) => errors.push(error.message) });
			listener.onMessage({ onBroadcast() {} });
			await settle();
			const { duplicate } = client;
			client.duplicate = () => { client.duplicate = duplicate; throw new Error('pool is busy'); };
			await elapse();
			expect(errors).toEqual(['Connection is closed.', 'pool is busy']);
			expect(waiting().map((timer) => timer.ms)).toEqual([2000]);
			reachable = true;
			await elapse();
			expect(opened).toBe(2);
			expect(waiting()).toEqual([]);
		});

		it('reports its connection errors once per streak', async () => {
			let clock = 1000;
			setRuntimeEnv({ clock: { monotonic: () => clock } });
			reachable = true;
			const subs = [];
			const { duplicate } = client;
			client.duplicate = (...args) => { const sub = duplicate(...args); subs.push(sub); return sub; };
			make().onMessage({ onBroadcast() {} });
			await settle();
			errSpy.mockClear();
			const fail = () => subs[0]._listeners.get('error')(new Error('connect ECONNREFUSED'));
			for (let i = 0; i < 20; i++) { fail(); clock += 2000; }
			expect(errSpy).toHaveBeenCalledTimes(1);
			clock += 60_000;
			fail();
			expect(errSpy).toHaveBeenCalledTimes(2);
		});
	});

	it('defers a mid-subscribe SUBSCRIBER_RESTORED until subscribe completes and ignores stale replaced subscribers', async () => {
		const client = mockRedisClient('smooth-gap-race:');
		let releasePsub;
		const psubGate = new Promise((resolve) => { releasePsub = resolve; });
		let failFirst = true;
		const subs = [];
		const origDuplicate = client.duplicate.bind(client);
		client.duplicate = (...args) => {
			const dup = origDuplicate(...args);
			subs.push(dup);
			if (failFirst) {
				failFirst = false;
				dup.subscribe = () => Promise.reject(new Error('transient'));
			} else {
				const origPsub = dup.psubscribe.bind(dup);
				dup.psubscribe = async (...patterns) => {
					await psubGate;
					return origPsub(...patterns);
				};
			}
			return dup;
		};
		const errSpy = vi.spyOn(console, 'error').mockImplementation(() => {});
		let gaps = 0;
		const coord = createSmoothCluster(client);
		try {
			coord.onMessage({ onRelayGap: () => { gaps++; } });
			await settle();
			expect(subs).toHaveLength(1);
			expect(gaps).toBe(0);

			// Reopen with a second subscriber whose psubscribe is still pending.
			coord.requestSync('__smooth:r1', 'u1', coord.instanceId, 'c1');
			await settle();
			expect(subs).toHaveLength(2);
			expect(gaps).toBe(0);

			// Stale torn-down first subscriber cannot trigger onRelayGap.
			subs[0]._listeners.get(SUBSCRIBER_RESTORED)();
			expect(gaps).toBe(0);

			// A mid-subscribe SUBSCRIBER_RESTORED on the active subscriber does not fire prematurely,
			// and merges cleanly with the pending recovery into one call once subscribe finishes.
			subs[1]._listeners.get(SUBSCRIBER_RESTORED)();
			expect(gaps).toBe(0);

			releasePsub();
			await settle();
			expect(gaps).toBe(1);

			// Also verify mid-subscribe SUBSCRIBER_RESTORED on a first subscriber (no prior failure).
			let releaseCleanPsub;
			const cleanGate = new Promise((resolve) => { releaseCleanPsub = resolve; });
			const cleanClient = mockRedisClient('smooth-gap-mid:');
			const cleanSubs = [];
			const origCleanDup = cleanClient.duplicate.bind(cleanClient);
			cleanClient.duplicate = (...args) => {
				const dup = origCleanDup(...args);
				cleanSubs.push(dup);
				const origPsub = dup.psubscribe.bind(dup);
				dup.psubscribe = async (...patterns) => {
					await cleanGate;
					return origPsub(...patterns);
				};
				return dup;
			};
			let cleanGaps = 0;
			const cleanCoord = createSmoothCluster(cleanClient);
			try {
				cleanCoord.onMessage({ onRelayGap: () => { cleanGaps++; } });
				await settle();
				expect(cleanSubs).toHaveLength(1);
				cleanSubs[0]._listeners.get(SUBSCRIBER_RESTORED)();
				expect(cleanGaps).toBe(0);
				releaseCleanPsub();
				await settle();
				expect(cleanGaps).toBe(1);
			} finally {
				releaseCleanPsub();
				cleanCoord.destroy();
			}
		} finally {
			releasePsub();
			errSpy.mockRestore();
			coord.destroy();
		}
	});

	it('catches sync and async onRelayGap failures via SMOOTH_HANDLER and tolerates omitted onRelayGap', async () => {
		const client = mockRedisClient('smooth-gap-err:');
		const subs = [];
		const origDuplicate = client.duplicate.bind(client);
		client.duplicate = (...args) => {
			const dup = origDuplicate(...args);
			subs.push(dup);
			return dup;
		};
		let clock = 1_000;
		setRuntimeEnv({ clock: { monotonic: () => clock } });
		const errSpy = vi.spyOn(console, 'error').mockImplementation(() => {});
		let mode = 'sync';
		const coord = createSmoothCluster(client);
		const older = createSmoothCluster(client);
		try {
			coord.onMessage({
				onRelayGap: () => {
					if (mode === 'sync') throw new Error('secret-topic-leak sync boom');
					return Promise.reject(new Error('secret-topic-leak async boom'));
				}
			});
			older.onMessage({});
			await settle();
			expect(subs).toHaveLength(2);

			// Older caller without onRelayGap handles restore silently.
			expect(() => subs[1]._listeners.get(SUBSCRIBER_RESTORED)()).not.toThrow();

			// Sync throw is caught, reported via SMOOTH_HANDLER with handler='onRelayGap' and redacted message.
			expect(() => subs[0]._listeners.get(SUBSCRIBER_RESTORED)()).not.toThrow();
			expect(errSpy).toHaveBeenCalledTimes(1);
			expect(errSpy.mock.calls[0][0]).not.toContain('secret-topic-leak');
			const syncRec = registeredRecord(errSpy.mock.calls[0][0], EXTENSIONS_ERROR_IDS.SMOOTH_HANDLER);
			expect(syncRec.attributes.handler).toBe('onRelayGap');

			// Async rejection after the 60 s quiet window is also caught and reported cleanly.
			mode = 'async';
			clock += 60_000;
			subs[0]._listeners.get(SUBSCRIBER_RESTORED)();
			await settle();
			expect(errSpy).toHaveBeenCalledTimes(2);
			expect(errSpy.mock.calls[1][0]).not.toContain('secret-topic-leak');
			const asyncRec = registeredRecord(errSpy.mock.calls[1][0], EXTENSIONS_ERROR_IDS.SMOOTH_HANDLER);
			expect(asyncRec.attributes.handler).toBe('onRelayGap');
		} finally {
			errSpy.mockRestore();
			coord.destroy();
			older.destroy();
			resetRuntimeEnv();
		}
	});
});
