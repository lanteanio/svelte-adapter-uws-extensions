// A Redis presence, cursor, group or rate limiter is a drop-in for the
// adapter's in-memory plugin of the same name. For every option both read,
// a value is accepted here exactly when the in-memory plugin accepts it: one
// refused only here makes an app that works on the in-memory plugin throw when
// moved, and one accepted only here lets an app depend on a value it could not
// move back with. The one exception is presence `heartbeat: 0`, which the
// in-memory plugin reads as "no heartbeat" and the Redis presence cannot
// honor: its heartbeat also renews the Redis TTL of every local entry.
// plugin-option-behaviour.test.js checks that the accepted values also behave
// the same.
import { describe, it, expect, beforeEach, afterEach, vi } from 'vitest';
import { createPresence as leadPresence } from 'svelte-adapter-uws/plugins/presence';
import { createCursor as leadCursor } from 'svelte-adapter-uws/plugins/cursor';
import { createGroup as leadGroup } from 'svelte-adapter-uws/plugins/groups';
import { createRateLimit as leadRateLimit } from 'svelte-adapter-uws/plugins/ratelimit';
import * as redisReplay from '../../src/redis/replay.js';
import * as pgReplay from '../../src/postgres/replay.js';
import { mockPgClient } from '../helpers/mock-pg.js';
import { mockPlatform } from '../helpers/mock-platform.js';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { subscribedWs } from '../helpers/mock-ws.js';
import { ODD_VALUES, describeValue } from '../helpers/plugin-option-values.js';
import { createPresence } from '../../src/redis/presence.js';
import { createCursor } from '../../src/redis/cursor.js';
import { createGroup } from '../../src/redis/groups.js';
import { createRateLimit } from '../../src/redis/ratelimit.js';

const plugins = [
	['presence', (o) => leadPresence(o), (redis, o) => createPresence(redis, o),
		['key', 'select', 'heartbeat', 'topicThrottle', 'transient', 'binary', 'clientUpdateFields', 'maxFieldsBytes', 'maxTotalFieldsBytes', 'maxTopicsPerConnection', 'grace', 'maxConnections', 'maxTopics']],
	['cursor', (o) => leadCursor(o), (redis, o) => createCursor(redis, o),
		['select', 'throttle', 'topicThrottle', 'binary', 'dictionary', 'maxConnections', 'maxTopics', 'maxDataBytes', 'maxTopicLength', 'minMove', 'position', 'viewport', 'backpressure']],
	['groups', (o) => leadGroup('room', o), (redis, o) => createGroup(redis, 'room', o),
		['meta', 'maxMembers', 'onJoin', 'onLeave', 'onFull', 'onClose']],
	['ratelimit', (o) => leadRateLimit({ points: 2, interval: 1000, ...o }), (redis, o) => createRateLimit(redis, { points: 2, interval: 1000, ...o }),
		['points', 'interval', 'blockDuration', 'keyBy', 'tenant', 'budget', 'maxBuckets', 'evictionSample', 'onEvict']]
];

/** The shared values the Redis side refuses on purpose. */
const exceptions = new Set(['presence.heartbeat=0', 'presence.heartbeat=-0']);

let warn;
let created;
beforeEach(() => {
	warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
	created = [];
});
afterEach(async () => {
	for (const value of created) {
		try { await value?.destroy?.(); } catch { /* best-effort */ }
	}
	warn.mockRestore();
});

function outcome(build) {
	try {
		created.push(build());
		return 'ok';
	} catch {
		return 'throws';
	}
}

const rows = [];
const keys = [];
for (const [name, lead, ours, options] of plugins) {
	for (const key of options) {
		keys.push([`${name}.${key}`, lead, key]);
		for (const value of ODD_VALUES) rows.push([`${name}.${key}=${describeValue(value)}`, lead, ours, key, value]);
	}
}

describe('options shared with the in-memory plugins', () => {
	it.each(rows)('%s: accepted here exactly when the in-memory plugin accepts it', (id, lead, ours, key, value) => {
		const leadResult = outcome(() => lead({ [key]: value }));
		const ourResult = outcome(() => ours(mockRedisClient(), { [key]: value }));
		if (exceptions.has(id)) {
			expect([leadResult, ourResult]).toEqual(['ok', 'throws']);
			return;
		}
		expect(ourResult).toBe(leadResult);
	});

	// Two plugins that both started refusing everything would still agree
	// above, so the in-memory side must accept enough values to compare.
	it.each(keys)('%s: the in-memory plugin accepts some of the values tried', (_id, lead, key) => {
		const accepted = ODD_VALUES.filter((value) => outcome(() => lead({ [key]: value })) === 'ok');
		expect(accepted.length).toBeGreaterThanOrEqual(3);
	});

	it.each(['30000', -5, Infinity, NaN])('presence heartbeat %s omits the zero-only warning', heartbeat => {
		expect(() => createPresence(mockRedisClient(), { heartbeat }))
			.toThrow(/^redis presence: heartbeat must be a number > 0 \(ms\)\.$/);
	});

	it('presence heartbeat: 0 names why the Redis presence refuses it', () => {
		expect(() => createPresence(mockRedisClient(), { heartbeat: 0 }))
			.toThrow(/each heartbeat also renews the Redis TTL of every local entry/);
	});
});

// Qualification also runs against the lead's supplied development tarball.
// Published adapter versions without this feature still run the store cases.
const leadPath = process.env.REPLAY_LEAD_ENTRY;
const leadReplay = leadPath ? await import(/* @vite-ignore */ leadPath) : await import('svelte-adapter-uws/plugins/replay');
const callerStores = [
	['sorted set', () => redisReplay.createReplay(mockRedisClient(), { size: 2 })],
	['stream', () => redisReplay.createReplay(mockRedisClient(), { storage: 'stream', size: 2 })],
	['postgres', () => pgReplay.createReplay(mockPgClient(), { size: 2, cleanupInterval: 0 })]
];

describe('replay publisher validation', () => {
	it.each(callerStores)('%s reads the method before storage and preserves its receiver', async (_label, factory) => {
		const store = factory();
		let reads = 0;
		const receiver = {
			get publish() {
				if (++reads > 1) throw new Error('second lookup');
				return function () { return this === receiver; };
			}
		};
		try {
			await expect(store.publish({}, 'topic', 'event', 1)).rejects.toThrow(TypeError);
			await expect(store.publish({ get publish() { throw new Error('lookup'); } }, 'topic', 'event', 1)).rejects.toThrow('lookup');
			expect(await store.seq('topic')).toBe(0);
			await expect(store.publish(receiver, 'topic', 'event', 1)).resolves.toEqual({
				outcome: 'committed', phase: 'complete', persisted: true, broadcasted: true, seq: 1
			});
			expect(reads).toBe(1);
		} finally { store.destroy(); }
	});
});

describe('counter-topic replay parity with the lead replay server', () => {
	it.each(callerStores)('%s matches the lead read(), since() and replay() generation contract', async (_label, factory) => {
		const leaderPlatform = mockPlatform();
		const followerPlatform = mockPlatform();
		const leader = leadReplay.createReplay({ size: 2 });
		const follower = factory();
		// The pinned adapter's since() returns what is left when the epoch matches, a newer one answers null once a message is gone.
		for (const n of [1, 2, 3]) leader.publish(leaderPlatform, 'probe', 'msg', { n });
		const leadReportsLoss = leader.since('probe', 0, leader.currentEpoch('probe')) === null;
		const wire = (p, stripLegacyTruncated = false) => p.sent
			.filter((s) => !stripLegacyTruncated || s.event !== 'truncated')
			.map(({ topic, event, data }) => ({ topic, event, data }));
		const compareWire = async (topic, sinceSeq, reqId, leaderEpoch, followerEpoch, expectedWatermark, expectTruncatedEvent = false) => {
			const ws = subscribedWs(topic, { id: 'u1' });
			leaderPlatform.reset();
			followerPlatform.reset();
			await leader.replay(ws, topic, sinceSeq, leaderPlatform, reqId, leaderEpoch);
			const actual = await follower.replay(ws, topic, sinceSeq, followerPlatform, reqId, followerEpoch);
			expect(actual).toBe(expectedWatermark);
			const truncatedFrames = followerPlatform.sent.filter((s) => s.event === 'truncated');
			expect(truncatedFrames).toHaveLength(expectTruncatedEvent ? 1 : 0);
			expect(leaderPlatform.sent.filter((s) => s.event === 'truncated')).toHaveLength(0);
			// Epoch numbers are scoped to a store. A stale cursor must report
			// the generation that owns the next read, even after a clear.
			if (leaderEpoch !== undefined && leaderEpoch !== leader.currentEpoch(topic)) {
				const terminal = epoch => [{ topic: '__replay:' + topic, event: 'rehydrate', data: { reqId, epoch } }];
				expect(wire(followerPlatform)).toEqual(terminal(await follower.currentEpoch(topic)));
				// The pinned adapter predates the rehydrate terminal for direct reads.
				expect([terminal(leader.currentEpoch(topic)), [
					{ topic: '__replay:' + topic, event: 'end', data: { reqId, truncated: true } }
				]]).toContainEqual(wire(leaderPlatform));
				return;
			}
			expect(wire(followerPlatform, expectTruncatedEvent)).toEqual(wire(leaderPlatform));
		};
		try {
			// Vacant topic: read() draws an expiring generation adopted by the first publish.
			const lVacant = leader.read('room', 0);
			const fVacant = await follower.read('room', 0);
			expect(fVacant).toEqual({ ...lVacant, epoch: fVacant.epoch });
			expect(fVacant.epoch).toBeGreaterThan(0);
			expect(await follower.read('room', 0, fVacant.epoch)).toEqual({ ...leader.read('room', 0, lVacant.epoch), epoch: fVacant.epoch });
			expect(await follower.read('room', 1, fVacant.epoch)).toEqual({ ...leader.read('room', 1, lVacant.epoch), epoch: fVacant.epoch });
			expect(await follower.read('room', 0, fVacant.epoch + 1)).toEqual({ ...leader.read('room', 0, lVacant.epoch + 1), epoch: fVacant.epoch });
			// clearTopic on an empty topic keeps its vacant generation.
			leader.clearTopic('room');
			await follower.clearTopic('room');
			expect(await follower.currentEpoch('room')).toBe(fVacant.epoch);
			expect(leader.currentEpoch('room')).toBe(lVacant.epoch);

			// First publish adopts the vacant generation; ring trim drops seq 1 on the third publish.
			for (const n of [1, 2, 3]) {
				leader.publish(leaderPlatform, 'room', 'msg', { n });
				await follower.publish(followerPlatform, 'room', 'msg', { n });
			}
			const lEpoch = leader.currentEpoch('room');
			const fEpoch = await follower.currentEpoch('room');
			expect(lEpoch).toBe(lVacant.epoch);
			expect(fEpoch).toBe(fVacant.epoch);

			// read() across valid, trimmed, out-of-range and malformed cursors, with matching, omitted and stale epochs.
			for (const cursor of [0, 1, 2, 3, 4, -1, 1.5, NaN]) {
				expect(await follower.read('room', cursor, fEpoch)).toEqual({ ...leader.read('room', cursor, lEpoch), epoch: fEpoch });
				expect(await follower.read('room', cursor)).toEqual({ ...leader.read('room', cursor), epoch: fEpoch });
				expect(await follower.read('room', cursor, fEpoch + 1)).toEqual({ ...leader.read('room', cursor, lEpoch + 1), epoch: fEpoch });
			}

			// since() honours matching, omitted and stale epochs.
			for (const cursor of [0, 1, 2, 3, -1]) {
				if (leadReportsLoss) expect(await follower.since('room', cursor, fEpoch)).toEqual(leader.since('room', cursor, lEpoch));
				expect(await follower.since('room', cursor)).toEqual(leader.since('room', cursor));
				expect(await follower.since('room', cursor, fEpoch + 1)).toEqual(leader.since('room', cursor, lEpoch + 1));
			}

			// replay() wire frames and watermarks for matching, stale, trimmed, omitted and malformed cursors.
			await compareWire('room', 1, 'r1', lEpoch, fEpoch, 3);
			await compareWire('room', 2, 'r2', lEpoch, fEpoch, 3);
			await compareWire('room', 3, 'r3', lEpoch, fEpoch, 3);
			await compareWire('room', 0, 'r4', lEpoch, fEpoch, 3, true);
			await compareWire('room', 1, 'r5', lEpoch + 1, fEpoch + 1, undefined);
			await compareWire('room', 2, 'r6', undefined, undefined, 3);
			await compareWire('room', -1, 'r7', lEpoch, fEpoch, undefined);

			// clearTopic on a written topic bumps the epoch so old cursors become stale.
			leader.clearTopic('room');
			await follower.clearTopic('room');
			const lAfter = leader.currentEpoch('room');
			const fAfter = await follower.currentEpoch('room');
			expect(fAfter).not.toBe(fEpoch);
			expect(await follower.read('room', 0, fEpoch)).toEqual({ ...leader.read('room', 0, lEpoch), epoch: fAfter });
			expect(await follower.since('room', 0, fEpoch)).toEqual(leader.since('room', 0, lEpoch));
			await compareWire('room', 2, 'r8', lEpoch, fEpoch, undefined);
		} finally { follower.destroy?.(); }
	});
});

describe.skipIf(!leadReplay.features?.callerSeq)('caller sequence parity with the lead replay server', () => {
	it.each(callerStores)('%s follows the lead refusal order and durable read contract', async (_label, factory) => {
		const platform = mockPlatform();
		const leader = leadReplay.createReplay({ size: 2 });
		const follower = factory();
		async function refusal(store, options) {
			try { await store.publish(platform, 'source', 'event', {}, options); }
			catch (error) { return [error.constructor.name, error.code, error.message]; }
			return null;
		}
		try {
			expect(leadReplay.features.callerSeq).toBe(true);
			for (const entry of [redisReplay, pgReplay]) {
				expect(entry.features.callerSeq).toBe(true);
				expect(Object.isFrozen(entry.features)).toBe(true);
			}
			await leader.publish(platform, 'source', 'event', {}, { seq: 10 });
			await follower.publish(platform, 'source', 'event', {}, { seq: 10 });
			for (const options of [null, {}, [], new Map(), { [Symbol('private')]: 1 }, { seq: -1 }, { seq: 1.5 },
				{ seq: false }, { seq: 'secret' }, { seq: 0n }, { seq: 2n ** 53n }, { relay: false }, { seq: 10n }, { seq: 13n }]) {
				expect(await refusal(follower, options)).toEqual(await refusal(leader, options));
			}
			for (const cursor of [0, 9, 10, 11, 13, 14, NaN]) {
				const oracle = leader.read('source', cursor, -1);
				const actual = await follower.read('source', cursor, -1);
				expect(actual).toEqual({ ...oracle, epoch: actual.epoch });
			}
		} finally { follower.destroy?.(); }
	});
});
