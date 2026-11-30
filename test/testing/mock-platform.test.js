// mockPlatform() against the adapter's own test platform: the member kinds it
// declares, and the refusals a test against the mock must meet the way it
// would meet them on the adapter.

import { afterAll, afterEach, beforeAll, describe, expect, it } from 'vitest';
import { assertPlatformContract, TEST_PLATFORM_CONTRACT } from 'svelte-adapter-uws/platform-contract';
import { mockPlatform } from '../../src/testing/mock-platform.js';
import { mockRedisClient } from '../../src/testing/mock-redis.js';
import { createPubSubBus } from '../../src/redis/pubsub.js';
import { createShardedBus } from '../../src/redis/sharded-pubsub.js';

let uWS;
try {
	uWS = (await import('uWebSockets.js')).default;
} catch {
	uWS = null;
}
const describeUWS = uWS ? describe : describe.skip;

/** A name ending in a lone high surrogate, at index 4. */
const LONE = 'lone' + String.fromCharCode(0xd800);
const UNPAIRED = 'Topic/event name contains an unpaired surrogate at index 4. Names must be well-formed Unicode.';

// The same calls on the adapter's test platform (a real server with one
// connected client that subscribes to ROOM and takes batch frames) and on the
// mock. Per call the two must agree on whether it threw, rejected or went
// through, on the error, on how many messages were delivered or recorded by
// then, and on how often the value's toJSON ran.
const ROOM = 'room';
const SYNC = 'oracle-sync';
const codec = { capability: 'oracle.codec', schemaVersion: 1, encode: () => null };

/**
 * `call` makes the same call on either platform. `counted: false` marks a
 * member whose deliveries the mock does not model (it has no connection for
 * `sendTo` to filter, and no sibling for `relayCoalesced`). `nativeTopic`
 * marks a member that asks uWS for the topic's subscriber count before it
 * reads the topic as a name: for a topic that is not a string the adapter
 * surfaces uWS's own error there, and the mock refuses it as a name.
 */
const MEMBERS = {
	publish: { call: (p, ws, t, e, d) => p.publish(t, e, d) },
	'topic().publish': { call: (p, ws, t, e, d) => p.topic(t).publish(e, d) },
	publishWire: { nativeTopic: true, call: (p, ws, t, e, d) => p.publishWire(t, e, d, codec) },
	publishWireBatch: { call: (p, ws, t, e, d) => p.publishWireBatch(t, e, [{ data: 1 }, { data: d }], codec) },
	// One topic, so the adapter sends the batch as one frame to its
	// batch-capable subscriber, which is the lane the mock stands for. A value
	// is refused in the second entry, to show the first is not delivered; a
	// name in the first, because both entries share the topic.
	publishBatched: {
		nativeTopic: true,
		call: (p, ws, t, e, d) => p.publishBatched([{ topic: t, event: 'first', data: 1 }, { topic: t, event: e, data: d }]),
		namesCall: (p, ws, t, e, d) => p.publishBatched([{ topic: t, event: e, data: d }, { topic: t, event: 'last', data: 1 }])
	},
	batch: { call: (p, ws, t, e, d) => p.batch([{ topic: ROOM, event: 'first', data: 1 }, { topic: t, event: e, data: d }]) },
	send: { call: (p, ws, t, e, d) => p.send(ws, t, e, d) },
	sendWire: { call: (p, ws, t, e, d) => p.sendWire(ws, t, e, d, codec) },
	sendWireBatch: { call: (p, ws, t, e, d) => p.sendWireBatch(ws, t, e, [{ data: 1 }, { data: d }], codec) },
	sendCoalesced: { call: (p, ws, t, e, d) => p.sendCoalesced(ws, { key: 'k', topic: t, event: e, data: d }) },
	relayCoalesced: { counted: false, call: (p, ws, t, e, d) => p.relayCoalesced(t, e, d, 'k') },
	sendTo: { counted: false, call: (p, ws, t, e, d) => p.sendTo(() => true, t, e, d) },
	publishGame: { nativeTopic: true, call: (p, ws, t, e, d) => p.publishGame(null, t, e, d, 1) },
	request: { call: (p, ws, t, e, d) => p.request(ws, e, d) }
};

/** Values with no JSON form, and their neighbours that have one. Built per call: one of them counts its own serializations. */
function refusalCases() {
	const cycle = {};
	cycle.self = cycle;
	const thrown = new RangeError('refused by toJSON');
	const counter = { runs: 0, toJSON() { this.runs++; return 'counted'; } };
	return {
		values: {
			'a BigInt': 10n,
			'a nested BigInt': { n: 10n },
			'a cycle': cycle,
			'a function': () => 1,
			'a symbol': Symbol('s'),
			'a toJSON that throws an Error': { toJSON() { throw thrown; } },
			'a toJSON that throws a string': { toJSON() { throw 'not an error'; } },
			'a toJSON that returns undefined': { toJSON() { return undefined; } },
			'a function inside an object': { fn: () => 1, kept: 1 },
			'undefined': undefined,
			'null': null,
			'a value that counts its serializations': counter
		},
		counter,
		names: {
			'a number as the topic': [5, 'event'],
			'no event': [ROOM, undefined],
			'a quote in the topic': ['say "hi"', 'event'],
			'a lone surrogate in the event': [ROOM, LONE],
			'a quote in the topic and a number as the event': ['a"b', 5],
			'a number as the topic and a quote in the event': [5, 'a"b'],
			'a quote in both': ['a"b', 'c"d'],
			'a quote in the topic and a BigInt': ['a"b', 'event', 10n],
			'a number as the event and a BigInt': [ROOM, 5, 10n]
		}
	};
}

/** How a call ended, in a form two platforms can be compared on. */
async function outcomeOf(run) {
	const describeError = (error) => ({
		type: error === null || typeof error !== 'object' ? typeof error : error.constructor.name,
		message: error === null || typeof error !== 'object' ? String(error) : error.message
	});
	let returned;
	try { returned = run(); }
	catch (error) { return { ended: 'threw', ...describeError(error) }; }
	if (returned === null || typeof returned !== 'object' || typeof returned.then !== 'function') return { ended: 'returned' };
	try { await returned; }
	catch (error) { return { ended: 'rejected', ...describeError(error) }; }
	return { ended: 'resolved' };
}

describeUWS('mockPlatform against the adapter test platform: refused names and values', () => {
	let server;
	let client;
	let serverWs;
	/** Messages the client has been delivered: an envelope or a request counts one, a batch frame its events. */
	let delivered = 0;
	let syncs = 0;
	/** @type {Map<number, () => void>} */
	const syncWaiters = new Map();

	/** Resolves once the client holds everything the server sent before this call: one socket, frames in order. */
	function drained() {
		const id = ++syncs;
		const arrived = new Promise((resolve) => syncWaiters.set(id, resolve));
		server.platform.send(serverWs, SYNC, 'mark', id);
		return arrived;
	}

	beforeAll(async () => {
		const { createTestServer } = await import('svelte-adapter-uws/testing');
		const { WebSocket } = await import('ws');
		server = await createTestServer({ handler: { open: (ws) => { serverWs = ws; } } });
		client = new WebSocket(server.wsUrl);
		client.on('message', (raw, isBinary) => {
			if (isBinary) return;
			let frame;
			try { frame = JSON.parse(raw.toString()); } catch { return; }
			if (frame.type === 'request') {
				delivered++;
				client.send(JSON.stringify({ type: 'reply', ref: frame.ref, data: null }));
			} else if (frame.type === 'batch') {
				delivered += frame.events.length;
			} else if (frame.topic === SYNC) {
				syncWaiters.get(frame.data)?.();
				syncWaiters.delete(frame.data);
			} else if (typeof frame.topic === 'string' && typeof frame.event === 'string') {
				delivered++;
			}
		});
		await new Promise((resolve, reject) => {
			client.on('open', resolve);
			client.on('error', reject);
		});
		client.send(JSON.stringify({ type: 'hello', caps: ['batch'] }));
		// The reply follows the hello on the socket, so the capability is in
		// place once this settles.
		await server.platform.request(serverWs, 'ready', null);
		server.platform.subscribe(serverWs, ROOM);
		delivered = 0;
	});

	afterAll(async () => {
		client?.close();
		await server?.close();
	});

	/** One call on both platforms: `{ adapter, mock }`, each the outcome, the count it left and the toJSON runs. */
	async function both(member, topic, event, pick, call = member.call) {
		const sides = {};
		for (const side of ['adapter', 'mock']) {
			const cases = refusalCases();
			const data = pick(cases);
			let outcome;
			let count;
			if (side === 'adapter') {
				const before = delivered;
				outcome = await outcomeOf(() => call(server.platform, serverWs, topic, event, data));
				await drained();
				count = delivered - before;
			} else {
				const mock = mockPlatform();
				const peer = {};
				// The one subscriber of ROOM, as on the server.
				mock.forEachSubscriber = (name, fn) => { if (name === ROOM) fn(peer); };
				outcome = await outcomeOf(() => call(mock, peer, topic, event, data));
				count = mock.published.length + mock.sent.length + mock.sentCoalesced.length + mock.requested.length;
			}
			sides[side] = { ...outcome, serialized: cases.counter.runs };
			if (member.counted !== false) sides[side].count = count;
		}
		return sides;
	}

	it.each(Object.keys(MEMBERS))('%s refuses the values the adapter refuses, when it does', async (name) => {
		const member = MEMBERS[name];
		const adapter = {};
		const mock = {};
		for (const label of Object.keys(refusalCases().values)) {
			const sides = await both(member, ROOM, 'event', (cases) => cases.values[label]);
			adapter[label] = sides.adapter;
			mock[label] = sides.mock;
		}
		expect(mock).toEqual(adapter);
	});

	it.each(Object.keys(MEMBERS))('%s refuses the names the adapter refuses, in its order', async (name) => {
		const member = MEMBERS[name];
		const adapter = {};
		const mock = {};
		for (const [label, [topic, event, data = 1]] of Object.entries(refusalCases().names)) {
			const sides = await both(member, topic, event, () => data, member.namesCall);
			if (member.nativeTopic && typeof topic !== 'string') {
				sides.adapter = { ended: sides.adapter.ended, count: sides.adapter.count };
				sides.mock = { ended: sides.mock.ended, count: sides.mock.count };
			}
			adapter[label] = sides.adapter;
			mock[label] = sides.mock;
		}
		expect(mock).toEqual(adapter);
	});

	it('the oracle sees the refusals it compares', async () => {
		// Guards the comparison itself: an oracle whose both sides let
		// everything through would pass on any mock.
		const refused = await both(MEMBERS.publish, ROOM, 'event', (cases) => cases.values['a BigInt']);
		expect(refused.adapter).toEqual({ ended: 'threw', type: 'TypeError', message: 'Do not know how to serialize a BigInt', serialized: 0, count: 0 });
		const sent = await both(MEMBERS.publish, ROOM, 'event', (cases) => cases.values['a value that counts its serializations']);
		expect(sent.adapter).toEqual({ ended: 'returned', serialized: 1, count: 1 });
		const prefix = await both(MEMBERS.batch, ROOM, 'event', (cases) => cases.values['a symbol']);
		expect(prefix.adapter.count).toBe(1);
		const whole = await both(MEMBERS.publishBatched, ROOM, 'event', (cases) => cases.values['a symbol']);
		expect(whole.adapter.count).toBe(0);
		const rejected = await both(MEMBERS.request, ROOM, 'event', (cases) => cases.values['a cycle']);
		expect(rejected.adapter.ended).toBe('rejected');
	});

	it('publishGame spends the seq before it serializes the sender id, as the adapter does', () => {
		const topic = 'game-id-order';
		const mock = mockPlatform();
		const seqs = (platform) => {
			const taken = [];
			for (const id of [10n, 7, { toJSON() { throw new Error('refused id'); } }, 'input-9']) {
				try { taken.push(platform.publishGame(null, topic, 'input', { x: 1 }, id).seq); }
				catch (error) { taken.push(error.constructor.name + ': ' + error.message); }
			}
			return taken;
		};
		const adapter = seqs(server.platform);
		expect(adapter).toEqual(['TypeError: Do not know how to serialize a BigInt', 2, 'Error: refused id', 4]);
		expect(seqs(mock)).toEqual(adapter);
	});
});

describe('mockPlatform and the adapter test platform contract', () => {
	it.each(['worker', 'connection'])('provides every declared member with its declared kind (%s context)', (context) => {
		expect(() => assertPlatformContract(mockPlatform(), TEST_PLATFORM_CONTRACT, { context })).not.toThrow();
	});
});

describe('mockPlatform.authorizeWireSubscribe', () => {
	it('keeps strict wire subscription authorization armed on this platform', () => {
		const p = mockPlatform();
		expect(() => p.authorizeWireSubscribe(null)).toThrow(TypeError);
		expect(p.wireSubscribeAuthorized).toBe(false);
		expect(p.authorizeWireSubscribe()).toBe('legacy');
		expect(p.wireSubscribeAuthorized).toBe(true);
		expect(p.authorizeWireSubscribe('strict')).toBe('strict');
		expect(() => p.authorizeWireSubscribe('other')).toThrow(TypeError);
		expect(p.authorizeWireSubscribe('legacy')).toBe('strict');
		expect(p.authorizeWireSubscribe()).toBe('strict');
		expect(mockPlatform().authorizeWireSubscribe()).toBe('legacy');
		p.reset();
		expect(p.wireSubscribeAuthorized).toBe(false);
		expect(p.authorizeWireSubscribe()).toBe('legacy');
	});
});

describe('mockPlatform.processId', () => {
	it('is a UUID, stable, and distinct per mock', () => {
		const a = mockPlatform();
		const b = mockPlatform();
		expect(a.processId).toMatch(/^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-8[0-9a-f]{3}-[0-9a-f]{12}$/);
		expect(a.processId).toBe(a.processId);
		expect(b.processId).not.toBe(a.processId);
	});
});

describe('mockPlatform.relayCoalesced', () => {
	it('records the key as the relay carries it and reports that no sibling was reached', () => {
		const p = mockPlatform();
		expect(p.relayCoalesced('room', 'move', { x: 1 }, 7)).toBe(false);
		expect(p.relayCoalesced('room', 'move', { x: 2 })).toBe(false);
		expect(p.relayCoalesced('room', 'move', { x: 3 }, null)).toBe(false);
		expect(p.relayedCoalesced).toEqual([
			{ topic: 'room', event: 'move', data: { x: 1 }, coalesceKey: '7' },
			{ topic: 'room', event: 'move', data: { x: 2 }, coalesceKey: '' },
			{ topic: 'room', event: 'move', data: { x: 3 }, coalesceKey: '' }
		]);
		p.reset();
		expect(p.relayedCoalesced).toEqual([]);
	});

	it('refuses a name the adapter refuses, before recording it', () => {
		const p = mockPlatform();
		expect(() => p.relayCoalesced(5, 'move', 1)).toThrow(new TypeError('Topic/event names must be strings.'));
		expect(() => p.relayCoalesced('a"b', 'move', 1)).toThrow("Topic/event name contains invalid character at index 1: 'a\"b'.");
		expect(() => p.relayCoalesced('room', LONE, 1)).toThrow(UNPAIRED);
		expect(p.relayedCoalesced).toEqual([]);
	});
});

describe('mockPlatform.authorizeDelivery', () => {
	const policy = () => true;

	it('keeps one policy and refuses a second, as the adapter does', () => {
		const p = mockPlatform();
		p.authorizeDelivery(policy, { timeoutMs: 100, maxPendingBytes: 4096 });
		expect(p.deliveryAuthorization).toEqual({ callback: policy, options: { timeoutMs: 100, maxPendingBytes: 4096 } });
		expect(() => p.authorizeDelivery(() => false)).toThrow(new Error('Delivery authorization is already configured'));
		expect(p.deliveryAuthorization.callback).toBe(policy);
		p.reset();
		expect(p.deliveryAuthorization).toBeNull();
		p.authorizeDelivery(policy, { timeoutMs: null });
		expect(p.deliveryAuthorization.callback).toBe(policy);
	});

	it.each([
		['a missing callback', [undefined], 'authorizeDelivery requires a function'],
		['null options', [policy, null], 'authorizeDelivery options must be an object'],
		['array options', [policy, []], 'authorizeDelivery options must be an object'],
		['an unknown option', [policy, { timeout: 5 }], 'Unknown authorizeDelivery option timeout'],
		['a zero byte bound', [policy, { maxPendingBytes: 0 }], 'Invalid authorizeDelivery maxPendingBytes'],
		['a fractional byte bound', [policy, { maxPendingBytes: 1.5 }], 'Invalid authorizeDelivery maxPendingBytes'],
		['a zero timeout', [policy, { timeoutMs: 0 }], 'Invalid authorizeDelivery timeoutMs'],
		['a timeout past the timer ceiling', [policy, { timeoutMs: 2147483648 }], 'Invalid authorizeDelivery timeoutMs']
	])('refuses %s with a TypeError and installs nothing', (_case, args, message) => {
		const p = mockPlatform();
		expect(() => p.authorizeDelivery(...args)).toThrow(new TypeError(message));
		expect(p.deliveryAuthorization).toBeNull();
	});
});

describe('mockPlatform topic and event names', () => {
	const ws = {};
	it.each([
		['publish', (p, t, e) => p.publish(t, e, 1)],
		['publishWire', (p, t, e) => p.publishWire(t, e, 1, {})],
		['publishBatched', (p, t, e) => p.publishBatched([{ topic: 'ok', event: 'ok', data: 1 }, { topic: t, event: e, data: 2 }])],
		['publishWireBatch', (p, t, e) => p.publishWireBatch(t, e, [{ data: 1 }], {})],
		['batch', (p, t, e) => p.batch([{ topic: t, event: e, data: 1 }])],
		['send', (p, t, e) => p.send(ws, t, e, 1)],
		['sendWire', (p, t, e) => p.sendWire(ws, t, e, 1, {})],
		['sendWireBatch', (p, t, e) => p.sendWireBatch(ws, t, e, [{ data: 1 }], {})],
		['sendCoalesced', (p, t, e) => p.sendCoalesced(ws, { key: 'k', topic: t, event: e, data: 1 })],
		['sendTo', (p, t, e) => p.sendTo(() => true, t, e, 1)]
	])('%s refuses what the adapter cannot frame and records nothing', (_member, call) => {
		const p = mockPlatform();
		expect(() => call(p, 5, 'event')).toThrow(new TypeError('Topic/event names must be strings.'));
		expect(() => call(p, 'topic', undefined)).toThrow(new TypeError('Topic/event names must be strings.'));
		expect(() => call(p, 'say "hi"', 'event')).toThrow('Names must not contain quotes, backslashes, or control characters.');
		expect(() => call(p, 'topic', LONE)).toThrow(UNPAIRED);
		expect([p.published, p.publishedBatches, p.sent, p.sentCoalesced]).toEqual([[], [], [], []]);
		// A well-formed surrogate pair is ordinary text.
		expect(() => call(p, 'room-' + String.fromCharCode(0xd83d, 0xde00), 'event')).not.toThrow();
	});

	it('an empty wire batch returns before any name is checked, as on the adapter', () => {
		const p = mockPlatform();
		expect(p.publishWireBatch(LONE, 'event', [], {})).toBe(false);
		expect(p.sendWireBatch(ws, 5, 'event', [], {})).toBe(1);
	});

	it('publishBatched checks only the entries left after a coalesce key replaced an earlier one', () => {
		const p = mockPlatform();
		p.publishBatched([
			{ topic: 'room', event: LONE, data: 1, coalesceKey: 'pos' },
			{ topic: 'room', event: 'move', data: 2, coalesceKey: 'pos' }
		]);
		expect(p.publishedBatches).toHaveLength(1);
		expect(() => p.publishBatched([
			{ topic: 'room', event: 'move', data: 1, coalesceKey: 'pos' },
			{ topic: 'room', event: LONE, data: 2, coalesceKey: 'pos' }
		])).toThrow(UNPAIRED);
		expect(p.publishedBatches).toHaveLength(1);
	});
});

describe('bus.wrap relayCoalesced and an unpaired surrogate', () => {
	const buses = [];
	afterEach(async () => {
		for (const bus of buses.splice(0)) await bus.deactivate();
	});

	it.each([['standard', createPubSubBus], ['sharded', createShardedBus]])('%s bus refuses it as the adapter does', async (_name, create) => {
		const bus = create(mockRedisClient('rc:'));
		buses.push(bus);
		const platform = mockPlatform();
		await bus.activate(platform);
		const wrapped = bus.wrap(platform);
		expect(() => wrapped.relayCoalesced('room', LONE, 1)).toThrow(UNPAIRED);
		expect(() => wrapped.relayCoalesced(LONE, 'move', 1)).toThrow('Topic/event name contains an unpaired surrogate at index 4');
	});
});

describe('mockPlatform wire members recording through publish', () => {
	it.each(['publish', 'publishWire'])('validates a separate call from inside a %s spy', method => {
		const p = mockPlatform();
		const record = p.publish;
		const original = p[method];
		p[method] = (...args) => {
			const nested = [...args];
			nested[2] = 10n;
			expect(() => original(...nested)).toThrow(TypeError);
			expect(() => record('other', 'event', 10n)).toThrow(TypeError);
			return original(...args);
		};
		let serialized = 0;
		const data = { toJSON() { serialized++; return 1; } };
		p.publishWireBatch('room', 'move', [{ data }], null);
		expect(serialized).toBe(1);
		expect(p.published).toHaveLength(1);
	});

	it('hand a spy on publish the four arguments the adapter publish takes, and serialize each value once', () => {
		const p = mockPlatform();
		const record = p.publish;
		const calls = [];
		p.publish = (...args) => {
			calls.push(args.length);
			return record(...args);
		};
		const value = { runs: 0, toJSON() { this.runs++; return 'v'; } };
		const codec = { capability: 'test.codec', shared: true, encode: () => new Uint8Array(1) };
		expect(p.publishWire('room', 'move', value, codec, { compress: true })).toBe(true);
		expect(p.publishWireBatch('room', 'move', [{ data: value }, { data: 2 }], codec)).toBe(true);
		expect(calls).toEqual([4, 4, 4]);
		expect(value.runs).toBe(2);
		expect(p.published.map((m) => m.data)).toEqual([value, value, 2]);
		expect(() => p.publish('room', 'move', 10n)).toThrow();
	});
});
