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
import { ODD_VALUES, describeValue } from '../helpers/plugin-option-values.js';
import { createPresence } from '../../src/redis/presence.js';
import { createCursor } from '../../src/redis/cursor.js';
import { createGroup } from '../../src/redis/groups.js';
import { createRateLimit } from '../../src/redis/ratelimit.js';

const plugins = [
	['presence', (o) => leadPresence(o), (redis, o) => createPresence(redis, o),
		['key', 'select', 'heartbeat', 'topicThrottle', 'transient', 'binary', 'clientUpdateFields', 'maxFieldsBytes', 'maxTotalFieldsBytes', 'maxTopicsPerConnection', 'grace', 'maxConnections']],
	['cursor', (o) => leadCursor(o), (redis, o) => createCursor(redis, o),
		['select', 'throttle', 'topicThrottle', 'binary', 'dictionary', 'maxConnections', 'maxTopics', 'maxDataBytes', 'maxTopicLength', 'minMove', 'position', 'viewport', 'backpressure']],
	['groups', (o) => leadGroup('room', o), (redis, o) => createGroup(redis, 'room', o),
		['meta', 'maxMembers', 'onJoin', 'onLeave', 'onFull', 'onClose']],
	['ratelimit', (o) => leadRateLimit({ points: 2, interval: 1000, ...o }), (redis, o) => createRateLimit(redis, { points: 2, interval: 1000, ...o }),
		['points', 'interval', 'blockDuration', 'keyBy', 'tenant', 'budget']]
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
			expect(leadReplay.features).toEqual({ callerSeq: true });
			for (const entry of [redisReplay, pgReplay]) {
				expect(entry.features).toEqual(leadReplay.features);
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
