import { describe, it, expect } from 'vitest';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { mockPlatform, PLATFORM_KEYS } from '../../src/testing/mock-platform.js';
import { createPubSubBus } from '../../src/redis/pubsub.js';
import { createShardedBus } from '../../src/redis/sharded-pubsub.js';
import { FORWARDED, PROVIDED_ANYWAY, wrapMismatches } from '../helpers/wrap-surface.js';

/** New adapter members fail here until the mock and both wrappers provide them. */
describe('Platform parity: bus wraps expose every adapter Platform member', () => {
	it('mockPlatform() exposes every member in PLATFORM_KEYS', () => {
		const platform = mockPlatform();
		const missing = PLATFORM_KEYS.filter((k) => platform[k] === undefined);
		expect(missing).toEqual([]);
	});

	it('createPubSubBus().wrap(platform) exposes every member', () => {
		const client = mockRedisClient('test:');
		const bus = createPubSubBus(client);
		const wrapped = bus.wrap(mockPlatform());
		const missing = PLATFORM_KEYS.filter((k) => wrapped[k] === undefined);
		expect(missing).toEqual([]);
	});

	it('createShardedBus().wrap(platform) exposes every member', () => {
		const client = mockRedisClient('test:');
		const bus = createShardedBus(client);
		const wrapped = bus.wrap(mockPlatform());
		const missing = PLATFORM_KEYS.filter((k) => wrapped[k] === undefined);
		expect(missing).toEqual([]);
	});

	it('pubsub wrap forwards maxPayloadLength as a live getter', () => {
		const platform = mockPlatform();
		const wrapped = createPubSubBus(mockRedisClient('test:')).wrap(platform);
		expect(wrapped.maxPayloadLength).toBe(1024 * 1024);

		platform.maxPayloadLength = 16 * 1024;
		expect(wrapped.maxPayloadLength).toBe(16 * 1024);
	});

	it('pubsub wrap delegates bufferedAmount to the underlying platform', () => {
		const platform = mockPlatform();
		platform.bufferedAmount = (ws) => ws.__buffered ?? 0;
		const wrapped = createPubSubBus(mockRedisClient('test:')).wrap(platform);
		expect(wrapped.bufferedAmount({ __buffered: 1234 })).toBe(1234);
	});

	it('mock trace extraction validates a carrier and returns only trace context', () => {
		const { trace } = mockPlatform();
		const traceparent = '00-0123456789abcdef0123456789abcdef-0123456789abcdef-01';
		expect(trace.extract({ traceparent: 'invalid' })).toBeNull();
		expect(trace.extract({ traceparent, unrelated: 'field' })).toEqual({ traceparent });
		expect(trace.extract(new Headers({ traceparent }))).toEqual({ traceparent });
	});

	it('pubsub wrap delegates onPublishRate to the underlying platform', () => {
		const platform = mockPlatform();
		const wrapped = createPubSubBus(mockRedisClient('test:')).wrap(platform);

		const seen = [];
		const unsubscribe = wrapped.onPublishRate((events) => seen.push(events));
		platform._emitPublishRate([{ topic: 'hot', messagesPerSec: 9999, bytesPerSec: 1024 }]);
		expect(seen).toHaveLength(1);
		expect(seen[0][0].topic).toBe('hot');
		expect(seen[0][0].deliveriesPerSec).toBe(0);
		platform._emitPublishRate([{ topic: 'hot', messagesPerSec: 2, bytesPerSec: 64, deliveriesPerSec: 8 }]);
		expect(seen[1][0].deliveriesPerSec).toBe(8);

		unsubscribe();
		platform._emitPublishRate([{ topic: 'cold', messagesPerSec: 1, bytesPerSec: 1 }]);
		expect(seen).toHaveLength(2); // unsubscribed
	});

	it('pubsub wrap forwards closedWsAborts as a live getter', () => {
		// Adapter 0.5.5 added `platform.closedWsAborts` (counter that
		// tracks how many times ws-targeted platform methods swallowed
		// a "closed websocket" throw). The wrap must surface it live so
		// operators reading the wrapped seam see the same number as
		// readers of the source platform.
		const platform = mockPlatform();
		const wrapped = createPubSubBus(mockRedisClient('test:')).wrap(platform);
		expect(wrapped.closedWsAborts).toBe(0);

		platform.closedWsAborts = 42;
		expect(wrapped.closedWsAborts).toBe(42);
	});

	it('sharded wrap forwards closedWsAborts as a live getter', () => {
		const platform = mockPlatform();
		const wrapped = createShardedBus(mockRedisClient('test:')).wrap(platform);
		expect(wrapped.closedWsAborts).toBe(0);

		platform.closedWsAborts = 7;
		expect(wrapped.closedWsAborts).toBe(7);
	});

	it('pubsub wrap forwards protection as a live getter', () => {
		// The adapter exposes a protection posture ('normal' | 'elevated' |
		// 'siege') that cluster-side admission code reads off the platform.
		// In a cluster the caller's platform reference IS the wrap result, so
		// the wrap must surface the live posture or admission reads a stale
		// value. Default 'normal'; a transition after wrap must propagate.
		const platform = mockPlatform();
		const wrapped = createPubSubBus(mockRedisClient('test:')).wrap(platform);
		expect(wrapped.protection).toBe('normal');

		platform.protection = 'siege';
		expect(wrapped.protection).toBe('siege');
	});

	it('sharded wrap forwards protection as a live getter', () => {
		const platform = mockPlatform();
		const wrapped = createShardedBus(mockRedisClient('test:')).wrap(platform);
		expect(wrapped.protection).toBe('normal');

		platform.protection = 'elevated';
		expect(wrapped.protection).toBe('elevated');
	});

	it.each([['pubsub', createPubSubBus], ['sharded', createShardedBus]])('%s wrap forwards ready as a live getter', (_name, create) => {
		const platform = mockPlatform();
		const wrapped = create(mockRedisClient('test:')).wrap(platform);
		expect(wrapped.ready).toBe(true);

		platform.ready = false;
		expect(wrapped.ready).toBe(false);

		// An adapter without the member: a readiness route must not read a guess.
		delete platform.ready;
		expect(wrapped.ready).toBeUndefined();
	});

	it.each([['pubsub', createPubSubBus], ['sharded', createShardedBus]])('%s wrap passes prepareSend and observeDelivery to the platform, or has neither', (_name, create) => {
		const platform = mockPlatform();
		const calls = [];
		const answers = { prepareSend: () => 1, observeDelivery: () => {} };
		for (const member of Object.keys(answers)) {
			platform[member] = function (...args) { calls.push([member, this === platform, args]); return answers[member]; };
		}
		const wrapped = create(mockRedisClient('test:')).wrap(platform);
		const codec = { capability: 'c', schemaVersion: 1, encode: () => null };
		const observer = () => {};
		expect(wrapped.prepareSend('room', 'x', { id: 1 }, codec, { seq: 4 })).toBe(answers.prepareSend);
		expect(wrapped.observeDelivery(observer)).toBe(answers.observeDelivery);
		expect(calls).toEqual([
			['prepareSend', true, ['room', 'x', { id: 1 }, codec, { seq: 4 }]],
			['observeDelivery', true, [observer]]
		]);

		delete platform.prepareSend;
		delete platform.observeDelivery;
		const older = create(mockRedisClient('test:')).wrap(platform);
		expect([older.prepareSend, older.observeDelivery]).toEqual([undefined, undefined]);
	});

	it.each([['pubsub', createPubSubBus], ['sharded', createShardedBus]])('%s wrap passes on what the adapter offers under a symbol', (_name, create) => {
		const platform = mockPlatform();
		const bus = create(mockRedisClient('test:'));
		for (const name of ['relay-watch', 'send-burst', 'page-joins']) {
			const slot = Symbol.for('adapter-uws.platform.' + name);
			expect(slot in bus.wrap(platform), name).toBe(false);
			// A platform made for one connection or hook inherits them.
			platform[slot] = () => {};
			expect(bus.wrap(Object.create(platform))[slot], name).toBe(platform[slot]);
		}
	});

	it('pubsub wrap forwards now / monotonic / random as live getters', () => {
		// The adapter projects its injectable clock and RNG onto the Platform
		// (`now` / `monotonic` functions, `random` object) from the runtime
		// module. Cluster-side per-message handlers read these off the wrapped
		// seam, so the wrap must surface them live or a seeded harness clock /
		// RNG never reaches the cluster handlers. Same live-getter contract the
		// protection forwarder uses: a post-wrap reassignment must propagate.
		const platform = mockPlatform();
		const wrapped = createPubSubBus(mockRedisClient('test:')).wrap(platform);
		expect(wrapped.now).toBe(platform.now);
		expect(wrapped.monotonic).toBe(platform.monotonic);
		expect(wrapped.random).toBe(platform.random);

		const seededNow = () => 1234;
		const seededMonotonic = () => 5678;
		const seededRandom = { float: () => 0.5, u32: () => 7, uuid: () => 'seed', bytes: (n) => Buffer.alloc(n) };
		platform.now = seededNow;
		platform.monotonic = seededMonotonic;
		platform.random = seededRandom;
		expect(wrapped.now).toBe(seededNow);
		expect(wrapped.now()).toBe(1234);
		expect(wrapped.monotonic).toBe(seededMonotonic);
		expect(wrapped.monotonic()).toBe(5678);
		expect(wrapped.random).toBe(seededRandom);
		expect(wrapped.random.u32()).toBe(7);
	});

	it('sharded wrap forwards now / monotonic / random as live getters', () => {
		const platform = mockPlatform();
		const wrapped = createShardedBus(mockRedisClient('test:')).wrap(platform);
		expect(wrapped.now).toBe(platform.now);
		expect(wrapped.monotonic).toBe(platform.monotonic);
		expect(wrapped.random).toBe(platform.random);

		const seededNow = () => 4321;
		const seededMonotonic = () => 8765;
		const seededRandom = { float: () => 0.25, u32: () => 9, uuid: () => 'seed', bytes: (n) => Buffer.alloc(n) };
		platform.now = seededNow;
		platform.monotonic = seededMonotonic;
		platform.random = seededRandom;
		expect(wrapped.now).toBe(seededNow);
		expect(wrapped.now()).toBe(4321);
		expect(wrapped.monotonic).toBe(seededMonotonic);
		expect(wrapped.monotonic()).toBe(8765);
		expect(wrapped.random).toBe(seededRandom);
		expect(wrapped.random.u32()).toBe(9);
	});

	it('pubsub wrap forwards hlc as a live getter', () => {
		// The adapter projects a hybrid logical clock onto the Platform. A
		// cluster-side handler that causally stamps an event reads `hlc` off
		// the wrapped platform, so a missing forwarder leaves cluster stamps
		// reading `undefined`. Same live-getter contract as now / monotonic:
		// a post-wrap reassignment must propagate by reference.
		const platform = mockPlatform();
		const wrapped = createPubSubBus(mockRedisClient('test:')).wrap(platform);
		expect(typeof wrapped.hlc).toBe('function');
		expect(wrapped.hlc).toBe(platform.hlc);

		const seededHlc = () => ({ wall: 1717, logical: 3, nodeId: 'seed' });
		platform.hlc = seededHlc;
		expect(wrapped.hlc).toBe(seededHlc);
		expect(wrapped.hlc()).toEqual({ wall: 1717, logical: 3, nodeId: 'seed' });
	});

	it('sharded wrap forwards hlc as a live getter', () => {
		const platform = mockPlatform();
		const wrapped = createShardedBus(mockRedisClient('test:')).wrap(platform);
		expect(typeof wrapped.hlc).toBe('function');
		expect(wrapped.hlc).toBe(platform.hlc);

		const seededHlc = () => ({ wall: 4321, logical: 9, nodeId: 'seed' });
		platform.hlc = seededHlc;
		expect(wrapped.hlc).toBe(seededHlc);
		expect(wrapped.hlc()).toEqual({ wall: 4321, logical: 9, nodeId: 'seed' });
	});

	it('pubsub wrap falls back to native clock / RNG / HLC when the platform omits them', () => {
		// The peer-dependency floor admits adapters that predate the injectable
		// runtime projection, where now / monotonic / random / hlc are undefined.
		// A cluster-side handler reading them off the wrapped seam must still get a
		// working clock / RNG / HLC - sourced from this package's own runtime - so
		// the wrap degrades gracefully instead of throwing 'undefined is not a
		// function'. Simulate such an adapter by deleting the projected members.
		const platform = mockPlatform();
		delete platform.now;
		delete platform.monotonic;
		delete platform.random;
		delete platform.hlc;
		const wrapped = createPubSubBus(mockRedisClient('test:')).wrap(platform);

		expect(typeof wrapped.now).toBe('function');
		expect(typeof wrapped.now()).toBe('number');
		expect(typeof wrapped.monotonic).toBe('function');
		expect(typeof wrapped.monotonic()).toBe('number');
		expect(typeof wrapped.random.float()).toBe('number');
		expect(typeof wrapped.random.u32()).toBe('number');
		expect(typeof wrapped.random.uuid()).toBe('string');
		expect(wrapped.random.bytes(4)).toHaveLength(4);

		const stamp = wrapped.hlc();
		expect(typeof stamp.wall).toBe('number');
		expect(typeof stamp.logical).toBe('number');
		expect(typeof stamp.nodeId).toBe('string');
		// The fallback HLC keeps the (wall, logical) pair strictly increasing
		// even within a coarse clock tick, the adapter's non-decreasing contract.
		const a = wrapped.hlc();
		const b = wrapped.hlc();
		expect(b.wall > a.wall || (b.wall === a.wall && b.logical > a.logical)).toBe(true);
	});

	it('sharded wrap falls back to native clock / RNG / HLC when the platform omits them', () => {
		const platform = mockPlatform();
		delete platform.now;
		delete platform.monotonic;
		delete platform.random;
		delete platform.hlc;
		const wrapped = createShardedBus(mockRedisClient('test:')).wrap(platform);

		expect(typeof wrapped.now).toBe('function');
		expect(typeof wrapped.now()).toBe('number');
		expect(typeof wrapped.monotonic).toBe('function');
		expect(typeof wrapped.monotonic()).toBe('number');
		expect(typeof wrapped.random.float()).toBe('number');
		expect(typeof wrapped.random.u32()).toBe('number');
		expect(typeof wrapped.random.uuid()).toBe('string');
		expect(wrapped.random.bytes(4)).toHaveLength(4);

		const stamp = wrapped.hlc();
		expect(typeof stamp.wall).toBe('number');
		expect(typeof stamp.logical).toBe('number');
		expect(typeof stamp.nodeId).toBe('string');
	});

	it('pubsub wrap prefers the platform clock / RNG / HLC over the fallback when present', () => {
		// The fallback must never shadow a projected member. A seeded harness
		// value set on the platform has to win, so the live reference still flows
		// to cluster handlers (the whole point of forwarding it live).
		const platform = mockPlatform();
		const seededNow = () => 999;
		const seededRandom = { float: () => 0.1, u32: () => 3, uuid: () => 'seed', bytes: (n) => Buffer.alloc(n) };
		const seededHlc = () => ({ wall: 7, logical: 1, nodeId: 'seed' });
		platform.now = seededNow;
		platform.random = seededRandom;
		platform.hlc = seededHlc;
		const wrapped = createPubSubBus(mockRedisClient('test:')).wrap(platform);

		expect(wrapped.now).toBe(seededNow);
		expect(wrapped.random).toBe(seededRandom);
		expect(wrapped.hlc).toBe(seededHlc);
	});

	it('pubsub wrap delegates forEachSubscriber to the underlying platform', () => {
		const platform = mockPlatform();
		const walked = [];
		platform.forEachSubscriber = (topic, fn) => { walked.push(topic); fn({ id: 'a' }, {}); };
		const wrapped = createPubSubBus(mockRedisClient('test:')).wrap(platform);

		const seen = [];
		wrapped.forEachSubscriber('room:1', (ws) => seen.push(ws.id));
		expect(walked).toEqual(['room:1']);
		expect(seen).toEqual(['a']);
	});

	it('sharded wrap delegates forEachSubscriber to the underlying platform', () => {
		const platform = mockPlatform();
		const walked = [];
		platform.forEachSubscriber = (topic, fn) => { walked.push(topic); fn({ id: 'b' }, {}); };
		const wrapped = createShardedBus(mockRedisClient('test:')).wrap(platform);

		const seen = [];
		wrapped.forEachSubscriber('room:2', (ws) => seen.push(ws.id));
		expect(walked).toEqual(['room:2']);
		expect(seen).toEqual(['b']);
	});

	it('pubsub wrap passes publishWire options (excludeWs sender exclusion) through to the platform', () => {
		// The adapter's publishWire accepts { excludeWs } to withhold a publish
		// from the originating socket. The wrap forwards publishWire by
		// reference, so the options argument - the codec too - must reach the
		// underlying platform intact or sender exclusion silently dies in a
		// cluster, where the caller's platform reference IS the wrap result.
		// publishWire is captured at wrap construction (same bind pattern as
		// send / sendCoalesced), so attach the recorder BEFORE wrapping.
		const platform = mockPlatform();
		const calls = [];
		platform.publishWire = (topic, event, data, wire, options) => {
			calls.push({ topic, event, data, wire, options });
			return true;
		};
		const wrapped = createPubSubBus(mockRedisClient('test:')).wrap(platform);

		const sender = { id: 'sender' };
		const codec = { capability: 'cursor.protocol:2', encode: () => null };
		wrapped.publishWire('room:1', 'update', { key: 'k', data: { x: 1 } }, codec, { excludeWs: sender });

		expect(calls).toHaveLength(1);
		expect(calls[0].topic).toBe('room:1');
		expect(calls[0].event).toBe('update');
		expect(calls[0].wire).toBe(codec);
		expect(calls[0].options).toEqual({ excludeWs: sender });
		expect(calls[0].options.excludeWs).toBe(sender);
	});

	it('sharded wrap passes publishWire options (excludeWs sender exclusion) through to the platform', () => {
		const platform = mockPlatform();
		const calls = [];
		platform.publishWire = (topic, event, data, wire, options) => {
			calls.push({ topic, event, data, wire, options });
			return true;
		};
		const wrapped = createShardedBus(mockRedisClient('test:')).wrap(platform);

		const sender = { id: 'sender' };
		const codec = { capability: 'cursor.protocol:2', encode: () => null };
		wrapped.publishWire('room:2', 'update', { key: 'k', data: { x: 2 } }, codec, { excludeWs: sender });

		expect(calls).toHaveLength(1);
		expect(calls[0].topic).toBe('room:2');
		expect(calls[0].event).toBe('update');
		expect(calls[0].wire).toBe(codec);
		expect(calls[0].options).toEqual({ excludeWs: sender });
		expect(calls[0].options.excludeWs).toBe(sender);
	});

	it('sharded wrap forwards maxPayloadLength / bufferedAmount / onPublishRate', () => {
		const platform = mockPlatform();
		// Methods are captured at wrap-construction (consistent with the
		// existing send / sendCoalesced bind pattern), so override the
		// mock methods BEFORE constructing the wrap.
		platform.bufferedAmount = (ws) => ws.__bytes ?? 0;
		const wrapped = createShardedBus(mockRedisClient('test:')).wrap(platform);

		// maxPayloadLength is a live getter, so post-wrap mutations propagate.
		platform.maxPayloadLength = 8 * 1024;
		expect(wrapped.maxPayloadLength).toBe(8 * 1024);

		expect(wrapped.bufferedAmount({ __bytes: 42 })).toBe(42);

		const seen = [];
		wrapped.onPublishRate((events) => seen.push(events));
		platform._emitPublishRate([{ topic: 't', messagesPerSec: 5, bytesPerSec: 5 }]);
		expect(seen).toHaveLength(1);
	});
});

const BUSES = [
	['pubsub', () => createPubSubBus(mockRedisClient('test:'))],
	['sharded', () => createShardedBus(mockRedisClient('test:'))]
];

/**
 * Adapters differ in which optional platform members they implement, and
 * callers feature-detect them (`if (!platform.batch)`) to fall back. A wrap
 * that bound a missing member threw at `bus.wrap(platform)`; one that exposed
 * a member its source lacks passed the caller's check and then threw on the
 * call. svelte-adapter-bunserve's real platform object is held to the same
 * rule by the cross-repo gate's bunserve-wrap rung.
 */
describe('Platform parity: a wrap leaves out what its source platform lacks', () => {
	for (const [name, createBus] of BUSES) {
		for (const traced of [false, true]) {
			it(`${name} wrap${traced ? ' with tracing on' : ''}: each missing member stays missing`, () => {
				const wrong = [];
				for (const key of FORWARDED) {
					if (Object.hasOwn(PROVIDED_ANYWAY, key)) continue;
					const platform = mockPlatform();
					platform.trace.enabled = traced;
					delete platform[key];
					expect(platform[key], key).toBeUndefined();
					let wrapped;
					try {
						wrapped = createBus().wrap(platform);
					} catch (err) {
						wrong.push(key + ': wrap threw ' + err.message);
						continue;
					}
					if (wrapped[key] !== undefined) wrong.push(key + ': ' + typeof wrapped[key]);
				}
				expect(wrong).toEqual([]);
			});
		}

		it(`${name} wrap: a platform with nothing but publish wraps and publishes`, () => {
			const published = [];
			const platform = { publish: (topic, event, data, options) => { published.push({ topic, event, data, options }); return true; } };
			const wrapped = createBus().wrap(platform);

			const present = FORWARDED.filter((k) => !Object.hasOwn(PROVIDED_ANYWAY, k) && wrapped[k] !== undefined);
			expect(present).toEqual([]);
			expect(wrapped.publish('room', 'msg', 1)).toBe(true);
			expect(published).toEqual([{ topic: 'room', event: 'msg', data: 1, options: undefined }]);
		});

		it(`${name} wrap: batch and publishBatched call the platform's member at call time`, () => {
			const platform = mockPlatform();
			const wrapped = createBus().wrap(platform);
			const { batch, publishBatched } = platform;
			const calls = [];
			platform.batch = (messages) => { calls.push('batch'); return batch(messages); };
			platform.publishBatched = (messages) => { calls.push('publishBatched'); return publishBatched(messages); };

			wrapped.batch([{ topic: 'room', event: 'a', data: 1 }]);
			wrapped.publishBatched([{ topic: 'room', event: 'b', data: 2 }]);
			expect(calls).toEqual(['batch', 'publishBatched']);
			expect(platform.published.map((m) => m.event)).toEqual(['a', 'b']);
		});

		it(`${name} wrap: topicEpoch answers through a replay tracker when the platform has none`, () => {
			const platform = mockPlatform();
			delete platform.topicEpoch;
			expect(createBus().wrap(platform).topicEpoch).toBeUndefined();

			platform.replay = { cachedEpoch: (t) => (t === 'chat' ? 7 : 0) };
			const wrapped = createBus().wrap(platform);
			expect(wrapped.topicEpoch('chat')).toBe(7);
			// The tracker is read when called, so a replacement is used.
			platform.replay = { cachedEpoch: () => 9 };
			expect(wrapped.topicEpoch('chat')).toBe(9);
		});
	}
});

describe('wrapMismatches: the check the bunserve-wrap rung applies to a real platform', () => {
	it('accepts a wrap that forwards what the platform has and fills in only its own members', () => {
		const platform = { publish: 'function', send: 'function', connections: 'number' };
		const wrap = {
			publish: 'function', send: 'function', connections: 'number', topic: 'function',
			now: 'function', monotonic: 'function', random: 'object', hlc: 'function',
			protection: 'string', closedWsAborts: 'number', traceContext: 'null'
		};
		expect(wrapMismatches(platform, wrap)).toEqual([]);
	});

	it('reports a member the wrap adds and one it drops', () => {
		expect(wrapMismatches({ publish: 'function', request: 'function' }, { publish: 'function', batch: 'function' }))
			.toEqual(['batch: platform undefined, wrap function', 'request: platform function, wrap undefined']);
	});

	it('compares a fallback member the platform does have, and a getter of another kind', () => {
		expect(wrapMismatches({ publish: 'function', hlc: 'function', pressure: 'object' }, { publish: 'function', hlc: 'undefined', pressure: 'throws' }))
			.toEqual(['hlc: platform function, wrap undefined', 'pressure: platform object, wrap throws']);
	});
});

/**
 * Framework conventions stashed on the source platform (e.g.
 * `platform.replay = createReplay(...)`) are NOT adapter Platform members
 * but downstream frameworks discover them by property access on whatever
 * platform reference they hold. When that reference is a `bus.wrap(...)`
 * result (the `configureCron({ bus })` path in svelte-realtime is the
 * known case), the wrap must forward them as live getters; otherwise the
 * framework's discovery falls through and the feature is silently dead.
 *
 * Drift on these forwards has the same shape as the parity gap above,
 * but the contract is wider than `PLATFORM_KEYS` so it lives in its own
 * describe block. Add a new `it()` here when svelte-realtime grows
 * another convention slot the wrap is expected to preserve.
 */
describe('Framework conventions: bus wraps preserve app-stashed properties', () => {
	it('pubsub wrap forwards platform.replay as a live getter', () => {
		const platform = mockPlatform();
		const wrapped = createPubSubBus(mockRedisClient('test:')).wrap(platform);

		expect(wrapped.replay).toBeUndefined();

		const replay = { publish: () => {}, seq: () => 0 };
		platform.replay = replay;
		expect(wrapped.replay).toBe(replay);

		platform.replay = undefined;
		expect(wrapped.replay).toBeUndefined();
	});

	it('sharded wrap forwards platform.replay as a live getter', () => {
		const platform = mockPlatform();
		const wrapped = createShardedBus(mockRedisClient('test:')).wrap(platform);

		expect(wrapped.replay).toBeUndefined();

		const replay = { publish: () => {}, seq: () => 0 };
		platform.replay = replay;
		expect(wrapped.replay).toBe(replay);
	});

	it('mockPlatform exposes a replay slot defaulting to undefined', () => {
		const platform = mockPlatform();
		expect('replay' in platform).toBe(true);
		expect(platform.replay).toBeUndefined();
	});

	it('pubsub wrap forwards platform.redis as a live getter', () => {
		const platform = mockPlatform();
		const wrapped = createPubSubBus(mockRedisClient('test:')).wrap(platform);
		expect(wrapped.redis).toBeUndefined();

		const client = { status: 'ready' };
		platform.redis = client;
		expect(wrapped.redis).toBe(client);
	});

	it('sharded wrap forwards platform.redis as a live getter', () => {
		const platform = mockPlatform();
		const wrapped = createShardedBus(mockRedisClient('test:')).wrap(platform);
		expect(wrapped.redis).toBeUndefined();

		const client = { status: 'ready' };
		platform.redis = client;
		expect(wrapped.redis).toBe(client);
	});

	it('pubsub wrap forwards platform.presence as a live getter', () => {
		const platform = mockPlatform();
		const wrapped = createPubSubBus(mockRedisClient('test:')).wrap(platform);
		expect(wrapped.presence).toBeUndefined();

		const presence = { list: () => [] };
		platform.presence = presence;
		expect(wrapped.presence).toBe(presence);
	});

	it('sharded wrap forwards platform.presence as a live getter', () => {
		const platform = mockPlatform();
		const wrapped = createShardedBus(mockRedisClient('test:')).wrap(platform);
		expect(wrapped.presence).toBeUndefined();

		const presence = { list: () => [] };
		platform.presence = presence;
		expect(wrapped.presence).toBe(presence);
	});

	it('pubsub wrap forwards platform.crdt as a live getter', () => {
		const platform = mockPlatform();
		const wrapped = createPubSubBus(mockRedisClient('test:')).wrap(platform);
		expect(wrapped.crdt).toBeUndefined();

		const crdt = { onMessage: () => {} };
		platform.crdt = crdt;
		expect(wrapped.crdt).toBe(crdt);
	});

	it('pubsub wrap forwards platform.clockFence as a live getter', () => {
		const platform = mockPlatform();
		const wrapped = createPubSubBus(mockRedisClient('test:')).wrap(platform);
		expect(wrapped.clockFence).toBeUndefined();

		const clockFence = { fenced: () => true };
		platform.clockFence = clockFence;
		expect(wrapped.clockFence).toBe(clockFence);
	});

	it('sharded wrap forwards platform.clockFence as a live getter', () => {
		const platform = mockPlatform();
		const wrapped = createShardedBus(mockRedisClient('test:')).wrap(platform);
		expect(wrapped.clockFence).toBeUndefined();

		const clockFence = { fenced: () => true };
		platform.clockFence = clockFence;
		expect(wrapped.clockFence).toBe(clockFence);
	});

	it('pubsub wrap forwards platform.clusterClock as a live getter', () => {
		const platform = mockPlatform();
		const wrapped = createPubSubBus(mockRedisClient('test:')).wrap(platform);
		expect(wrapped.clusterClock).toBeUndefined();

		const clusterClock = { now: () => 1, stamp: () => 1 };
		platform.clusterClock = clusterClock;
		expect(wrapped.clusterClock).toBe(clusterClock);
	});

	it('sharded wrap forwards platform.clusterClock as a live getter', () => {
		const platform = mockPlatform();
		const wrapped = createShardedBus(mockRedisClient('test:')).wrap(platform);
		expect(wrapped.clusterClock).toBeUndefined();

		const clusterClock = { now: () => 1, stamp: () => 1 };
		platform.clusterClock = clusterClock;
		expect(wrapped.clusterClock).toBe(clusterClock);
	});

	it('sharded wrap forwards platform.crdt as a live getter', () => {
		const platform = mockPlatform();
		const wrapped = createShardedBus(mockRedisClient('test:')).wrap(platform);
		expect(wrapped.crdt).toBeUndefined();

		const crdt = { onMessage: () => {} };
		platform.crdt = crdt;
		expect(wrapped.crdt).toBe(crdt);
	});

	it('pubsub wrap forwards platform.smooth as a live getter', () => {
		const platform = mockPlatform();
		const wrapped = createPubSubBus(mockRedisClient('test:')).wrap(platform);
		expect(wrapped.smooth).toBeUndefined();

		const smooth = { onMessage: () => {} };
		platform.smooth = smooth;
		expect(wrapped.smooth).toBe(smooth);
	});

	it('sharded wrap forwards platform.smooth as a live getter', () => {
		const platform = mockPlatform();
		const wrapped = createShardedBus(mockRedisClient('test:')).wrap(platform);
		expect(wrapped.smooth).toBeUndefined();

		const smooth = { onMessage: () => {} };
		platform.smooth = smooth;
		expect(wrapped.smooth).toBe(smooth);
	});

	it('mockPlatform exposes a smooth slot defaulting to undefined', () => {
		const platform = mockPlatform();
		expect('smooth' in platform).toBe(true);
		expect(platform.smooth).toBeUndefined();
	});
});
