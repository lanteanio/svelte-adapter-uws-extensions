// mockPlatform() against the adapter's own test platform: the member kinds it
// declares, and the refusals a test against the mock must meet the way it
// would meet them on the adapter.

import { afterAll, afterEach, beforeAll, describe, expect, it } from 'vitest';
import { createTestServer } from 'svelte-adapter-uws/testing';
import { assertPlatformContract, TEST_PLATFORM_CONTRACT } from 'svelte-adapter-uws/platform-contract';
import { observeSubscriptionRemovals, trackedSubscribe, trackedUnsubscribe } from 'svelte-adapter-uws/subscriptions';
import { once } from 'node:events';
import { mockWs } from '../../src/testing/mock-ws.js';
import { registerPluginOwnedPrefix } from '../../src/shared/ws-subscriptions.js';
import { mockPlatform } from '../../src/testing/mock-platform.js';
import { mockRedisClient } from '../../src/testing/mock-redis.js';
import { createPubSubBus } from '../../src/redis/pubsub.js';
import { createPresence } from '../../src/redis/presence.js';
import { createShardedBus } from '../../src/redis/sharded-pubsub.js';

let uWS;
try {
	uWS = (await import('svelte-adapter-uws/internal/native')).default;
} catch {
	uWS = null;
}
const describeUWS = uWS ? describe : describe.skip;

/** A name ending in a lone high surrogate, at index 4. */
const LONE = 'lone' + String.fromCharCode(0xd800);
const UNPAIRED = 'Topic/event name contains an unpaired surrogate at index 4. Names must be well-formed Unicode.';
const batchShapeError = index => 'platform.batch requires messages[' + index + '] to have string topic and event fields. Pass an object such as { topic, event, data } at that index.';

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
 * member whose deliveries the mock does not model (it has no sibling for
 * `relayCoalesced`).
 */
const MEMBERS = {
	publish: { call: (p, ws, t, e, d) => p.publish(t, e, d) },
	'topic().publish': { call: (p, ws, t, e, d) => p.topic(t).publish(e, d) },
	publishWire: { call: (p, ws, t, e, d) => p.publishWire(t, e, d, codec) },
	publishWireBatch: { call: (p, ws, t, e, d) => p.publishWireBatch(t, e, [{ data: 1 }, { data: d }], codec) },
	// One topic, so the adapter sends the batch as one frame to its
	// batch-capable subscriber, which is the lane the mock stands for. A value
	// is refused in the second entry, to show the first is not delivered; a
	// name in the first, because both entries share the topic.
	publishBatched: {
		call: (p, ws, t, e, d) => p.publishBatched([{ topic: t, event: 'first', data: 1 }, { topic: t, event: e, data: d }]),
		namesCall: (p, ws, t, e, d) => p.publishBatched([{ topic: t, event: e, data: d }, { topic: t, event: 'last', data: 1 }])
	},
	batch: { call: (p, ws, t, e, d) => p.batch([{ topic: ROOM, event: 'first', data: 1 }, { topic: t, event: e, data: d }]) },
	send: { call: (p, ws, t, e, d) => p.send(ws, t, e, d) },
	sendWire: { call: (p, ws, t, e, d) => p.sendWire(ws, t, e, d, codec) },
	sendWireBatch: { call: (p, ws, t, e, d) => p.sendWireBatch(ws, t, e, [{ data: 1 }, { data: d }], codec) },
	sendCoalesced: { call: (p, ws, t, e, d) => p.sendCoalesced(ws, { key: 'k', topic: t, event: e, data: d }) },
	relayCoalesced: { counted: false, call: (p, ws, t, e, d) => p.relayCoalesced(t, e, d, 'k') },
	sendTo: { call: (p, ws, t, e, d) => p.sendTo(() => true, t, e, d) },
	publishGame: { call: (p, ws, t, e, d) => p.publishGame(null, t, e, d, 1) },
	request: { call: (p, ws, t, e, d) => p.request(ws, e, d) },
	requestTopic: { call: (p, ws, t, e, d) => p.requestTopic(t, e, d) }
};
if (Object.hasOwn(TEST_PLATFORM_CONTRACT.members, 'prepareSend')) {
	const twice = (ws, send) => [send(ws), send(ws)];
	MEMBERS.prepareSend = { call: (p, ws, t, e, d) => twice(ws, p.prepareSend(t, e, d)) };
	MEMBERS['prepareSend with a codec'] = { call: (p, ws, t, e, d) => twice(ws, p.prepareSend(t, e, d, codec)) };
}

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
			'an ArrayBuffer view as the topic': [new Uint8Array([97]), 'event'],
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

/** How a call ended, including its return or resolved value, so two platforms can be compared directly. */
async function outcomeOf(run) {
	const describeError = (error) => ({
		type: error === null || typeof error !== 'object' ? typeof error : error.constructor.name,
		message: error === null || typeof error !== 'object' ? String(error) : error.message
	});
	let returned;
	try { returned = run(); }
	catch (error) {
		return { ended: 'threw', ...describeError(error) };
	}
	if (returned === null || typeof returned !== 'object' || typeof returned.then !== 'function') {
		return { ended: 'returned', value: returned };
	}
	try { return { ended: 'resolved', value: await returned }; }
	catch (error) { return { ended: 'rejected', ...describeError(error) }; }
}

describeUWS('mockPlatform against the adapter test platform: refused names and values', () => {
	let server;
	let client;
	let serverWs;
	let oracleMock;
	let oracleWs;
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
		const { WebSocket } = await import('ws');
		server = await createTestServer({ handler: { open: (ws) => { serverWs = ws; } } });
		client = new WebSocket(server.wsUrl);
		client.on('message', (raw, isBinary) => {
			if (isBinary) return;
			let frame;
			try { frame = JSON.parse(raw.toString()); } catch { return; }
			if (frame.type === 'request') {
				delivered++;
				client.send(JSON.stringify({ type: 'reply', ref: frame.ref }));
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
		await server.platform.subscribe(serverWs, ROOM);
		oracleMock = mockPlatform();
		oracleWs = mockWs();
		await oracleMock.subscribe(oracleWs, ROOM);
		delivered = 0;
	});

	afterAll(async () => {
		client?.close();
		await server?.close();
	});

	/** One call on both platforms: `{ adapter, mock }`, each the outcome, return value, count and toJSON runs. */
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
				// Keep oracleMock's topicSeqs and subscriptions in lockstep with
				// server.platform across every call so returned seq values match.
				oracleMock.published.length = 0;
				oracleMock.publishedBatches.length = 0;
				oracleMock.sent.length = 0;
				oracleMock.sentCoalesced.length = 0;
				oracleMock.requested.length = 0;
				outcome = await outcomeOf(() => call(oracleMock, oracleWs, topic, event, data));
				count = oracleMock.published.length + oracleMock.sent.length + oracleMock.sentCoalesced.length + oracleMock.requested.length;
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

	it.each(Object.keys(MEMBERS))('%s refuses invalid names with the expected delivery count and error', async (name) => {
		const member = MEMBERS[name];
		const adapter = {};
		const mock = {};
		const batchShapes = [];
		for (const [label, [topic, event, data = 1]] of Object.entries(refusalCases().names)) {
			const sides = await both(member, topic, event, () => data, member.namesCall);
			if (name === 'batch' && (typeof topic !== 'string' || typeof event !== 'string')) {
				batchShapes.push(sides);
				continue;
			}
			adapter[label] = sides.adapter;
			mock[label] = sides.mock;
		}
		expect(mock).toEqual(adapter);
		if (name === 'batch') {
			// Older adapters checked types at delivery. Require one consistent
			// contract across all malformed destinations, including mixed faults.
			const refusal = { ended: 'threw', type: 'TypeError', serialized: 0 };
			const legacy = batchShapes.map(() => ({ ...refusal, count: 1, message: 'Topic/event names must be strings.' }));
			const upfront = batchShapes.map(() => ({ ...refusal, count: 0, message: batchShapeError(1) }));
			expect(batchShapes.length).toBeGreaterThan(0);
			expect(batchShapes.map(sides => sides.mock)).toEqual(upfront);
			expect([legacy, upfront]).toContainEqual(batchShapes.map(sides => sides.adapter));
		}
	});

	it('the oracle sees the refusals it compares', async () => {
		// Guards the comparison itself: an oracle whose both sides let
		// everything through would pass on any mock.
		const refused = await both(MEMBERS.publish, ROOM, 'event', (cases) => cases.values['a BigInt']);
		expect(refused.adapter).toEqual({ ended: 'threw', type: 'TypeError', message: 'Do not know how to serialize a BigInt', serialized: 0, count: 0 });
		const sent = await both(MEMBERS.publish, ROOM, 'event', (cases) => cases.values['a value that counts its serializations']);
		expect(sent.adapter).toEqual({ ended: 'returned', value: true, serialized: 1, count: 1 });
		const filtered = await both(MEMBERS.sendTo, 'no-subscribers', 'event', (cases) => cases.values['a value that counts its serializations']);
		expect(filtered.adapter).toEqual({ ended: 'returned', value: 1, serialized: 1, count: 1 });
		expect(filtered.mock).toEqual(filtered.adapter);
		const unsubscribed = await both({ ...MEMBERS.publish, counted: false }, 'no-subscribers', 'event', () => 1);
		expect(unsubscribed.adapter.value).toBe(false);
		expect(unsubscribed.mock).toEqual(unsubscribed.adapter);
		const prefix = await both(MEMBERS.batch, ROOM, 'event', (cases) => cases.values['a symbol']);
		expect(prefix.adapter.count).toBe(1);
		const whole = await both(MEMBERS.publishBatched, ROOM, 'event', (cases) => cases.values['a symbol']);
		expect(whole.adapter.count).toBe(0);
		const rejected = await both(MEMBERS.request, ROOM, 'event', (cases) => cases.values['a cycle']);
		expect(rejected.adapter.ended).toBe('rejected');
	});

	it('matches native membership and tracked plugin membership through attach and release', async () => {
		async function sample(platform, ws) {
			const topic = 'tracked-membership';
			const walked = () => {
				let count = 0;
				platform.forEachSubscriber(topic, () => { count++; });
				return count;
			};
			ws.subscribe(topic);
			const native = [platform.subscribers(topic), walked()];
			ws.unsubscribe(topic);
			// A direct join that the adapter can see also takes part in
			// leaves made on the other API. Older releases lack both.
			if (native[1]) {
				await platform.subscribe(ws, topic);
				expect(ws.unsubscribe(topic)).toBe(true);
				expect([platform.subscribers(topic), walked()]).toEqual([0, 0]);
				expect(platform.publishGame(null, topic, 'update', 2).delivered).toBe(0);
				expect(await platform.requestTopic(topic, 'ready', null)).toEqual([]);
				ws.subscribe(topic);
				expect(platform.unsubscribe(ws, topic)).toBe(true);
				expect([platform.subscribers(topic), walked()]).toEqual([0, 0]);
				const full = 'x'.repeat(256), prefix = '__membership:';
				registerPluginOwnedPrefix(prefix);
				for (const invalid of [new TextEncoder().encode(topic), '', 'bad"topic', LONE, full + 'x', prefix + prefix + full]) {
					expect(() => ws.subscribe(invalid)).toThrow('Invalid WebSocket subscription topic');
				}
				expect(platform.subscribers(topic)).toBe(0);
				expect(ws.subscribe(prefix + full)).toBe(true);
				expect(ws.unsubscribe(prefix + full)).toBe(true);
			}
			trackedSubscribe(ws, topic);
			try {
				const tracked = [platform.subscribers(topic), walked(), platform.publish(topic, 'put', 1)];
				const game = platform.publishGame(null, topic, 'update', 2).delivered;
				const replies = (await platform.requestTopic(topic, 'ready', null)).length;
				return { native, tracked, game, replies };
			} finally { trackedUnsubscribe(ws, topic); }
		}
		const mockWsOpen = mockWs();
		const platform = mockPlatform({ sockets: [mockWsOpen] });
		const before = delivered;
		const real = await sample(server.platform, serverWs);
		await drained();
		const simulated = await sample(platform, mockWsOpen);
		expect(simulated).toEqual({ native: [1, 1], tracked: [1, 1, true], game: 1, replies: 1 });
		// Older adapters leave a socket out of the walk that only called ws.subscribe().
		expect([simulated, { ...simulated, native: [1, 0] }]).toContainEqual(real);
		expect(delivered - before).toBe(3);
		expect(platform.subscribers('tracked-membership')).toBe(0);
		expect(server.platform.subscribers('tracked-membership')).toBe(0);
	});

	it('recognizes the presence subscription installed by the public join API', async () => {
		async function sample(platform, ws) {
			const presence = createPresence(mockRedisClient(), { key: 'id' });
			try {
				await presence.join(ws, 'room:lobby', platform);
				const current = [
					platform.subscribers('__presence:room:lobby'),
					platform.publish('__presence:room:lobby', 'observation', 1)
				];
				await presence.leave(ws, platform, 'room:lobby');
				return [...current, platform.subscribers('__presence:room:lobby')];
			} finally { presence.destroy(); }
		}
		const peer = mockWs({ id: 'user-1' });
		const adapter = await sample(server.platform, serverWs);
		await drained();
		expect(adapter).toEqual([1, true, 0]);
		expect(await sample(mockPlatform({ sockets: [peer] }), peer)).toEqual(adapter);
		expect(await sample(mockPlatform(), mockWs({ id: 'user-2' }))).toEqual(adapter);
	});

	it('matches observer refusal and the abort count without socket user data', async () => {
		async function sample(platform) {
			const before = platform.closedWsAborts;
			const verdict = await platform.checkSubscribe({}, 'observer', { requireGrant: true });
			return { verdict, aborts: platform.closedWsAborts - before };
		}
		const adapter = await sample(server.platform);
		expect(adapter).toEqual({ verdict: 'FORBIDDEN', aborts: 1 });
		expect(await sample(mockPlatform())).toEqual(adapter);
	});

	it('publishGame matches the installed adapter id serialization and sequence order', () => {
		const topic = 'game-id-order';
		const mock = mockPlatform();
		const seqs = (platform) => {
			const taken = [];
			for (const id of [10n, 7, { toJSON() { throw new Error('refused id'); } }, () => {}, Symbol('s'), 'input-9']) {
				try { taken.push(platform.publishGame(null, topic, 'input', { x: 1 }, id).seq); }
				catch (error) { taken.push(error.constructor.name + ': ' + error.message); }
			}
			return taken;
		};
		const adapter = seqs(server.platform);
		expect(seqs(mock)).toEqual(adapter);
		const refusal = 'GameSerializationError: game data or id has no wire representation';
		expect(adapter).toEqual([refusal, 1, refusal, refusal, refusal, 2]);
	});

	it('keeps received JSON and binary frames outside the origin sequence and commit reports', () => {
		const topic = 'external-receive-room';
		for (const p of [server.platform, mockPlatform()]) {
			const seen = [];
			const onCommit = receipt => seen.push(receipt);
			for (const wire of [undefined, codec]) {
				p.deliverReceived(topic, 'e', 1, { wire, onCommit });
				p.deliverReceived(topic, 'e', 1, { seq: 25, epoch: 0, wire, onCommit });
			}
			expect(seen).toEqual([]);
			expect(p.publishGame(null, topic, 'e', 1).seq).toBe(1);
		}
	});

	it('reports coalesced publishBatched entries in adapter order', () => {
		const messages = ['early', 'middle', 'late', 'last'].map((event, index) => ({
			topic: 'batch-order', event, data: index, coalesceKey: index % 2 === 0 ? 'move' : undefined
		}));
		function publish(p) {
			const seen = [];
			p.publishBatched(messages, { onCommit: ({ event }) => seen.push(event) });
			return seen;
		}
		const expected = publish(server.platform);
		const mock = mockPlatform();
		expect(expected).toHaveLength(3);
		expect(publish(mock)).toEqual(expected);
		expect(mock.published.map(entry => entry.event)).toEqual(expected);
	});

	it('shares one per-topic sequence counter across every publish lane', () => {
		const topic = 'shared-seq-room';
		const exercise = (p) => {
			const taken = [];
			p.publish(topic, 'e', 1);
			taken.push(p.publishGame(null, topic, 'g', 1).seq);
			p.topic(topic).created({ id: 1 });
			taken.push(p.publishGame(null, topic, 'g', 1).seq);
			p.publish(topic, 'e', 1, { seq: false });
			p.publish(topic, 'e', 1, { seq: null });
			p.publish(topic, 'e', 1, { seq: 99 });
			try { p.publish(topic, 'e', 10n); } catch { /* refused before stamp */ }
			taken.push(p.publishGame(null, topic, 'g', 1).seq);
			p.publishWire(topic, 'e', 1, codec);
			taken.push(p.publishGame(null, topic, 'g', 1).seq);
			p.publishWireBatch(topic, 'e', [{ data: 1 }, { data: 2, seq: false }, { data: 3, seq: 88 }], codec);
			taken.push(p.publishGame(null, topic, 'g', 1).seq);
			p.batch([{ topic, event: 'a', data: 1 }, { topic, event: 'b', data: 2, options: { seq: false } }]);
			taken.push(p.publishGame(null, topic, 'g', 1).seq);
			p.publishBatched([
				{ topic, event: 'a', data: 1, coalesceKey: 'k' },
				{ topic, event: 'b', data: 2, coalesceKey: 'k' },
				{ topic, event: 'c', data: 3 }
			]);
			taken.push(p.publishGame(null, topic, 'g', 1).seq);
			return taken;
		};
		const adapter = exercise(server.platform);
		const mock = mockPlatform();
		expect(exercise(mock)).toEqual(adapter);
		expect(adapter).toEqual([2, 4, 5, 7, 9, 11, 14]);
		mock.reset();
		expect(mock.publishGame(null, topic, 'g', 1).seq).toBe(1);
	});
	it('matches the sequence spellings and the delivered prefix of each public member', async () => {
		const members = {
			publish: (p, ws, t, e, d) => p.publish(t, e, 1, { seq: d }),
			scoped: (p, ws, t, e, d) => p.topic(t).publish(e, 1, { seq: d }),
			wire: (p, ws, t, e, d) => p.publishWire(t, e, 1, codec, Object.create({ seq: d })),
			wireEntry: (p, ws, t, e, d) => p.publishWireBatch(t, e, [{ data: 1 }, { data: 2, seq: d }], codec),
			wireShared: (p, ws, t, e, d) => p.publishWireBatch(t, e, [{ data: 1 }], codec, { seq: d }),
			emptyWire: (p, ws, t, e, d) => p.publishWireBatch(t, e, [], codec, Object.create({ seq: d })),
			send: (p, ws, t, e, d) => p.send(ws, t, e, 1, { seq: d }),
			sendWire: (p, ws, t, e, d) => p.sendWire(ws, t, e, 1, codec, { seq: d }),
			sendWireBatch: (p, ws, t, e, d) => p.sendWireBatch(ws, t, e, [{ data: 1, seq: d }], codec, { seq: d }),
			batch: (p, ws, t, e, d) => p.batch([{ topic: t, event: e, data: 1 }, { topic: t, event: e, data: 2, options: { seq: d } }]),
			publishBatched: (p, ws, t, e, d) => p.publishBatched([{ topic: t, event: e, data: 1 }, { topic: t, event: e, data: 2, options: { seq: d } }])
		};
		for (const [member, call] of Object.entries(members)) {
			for (const seq of [undefined, null, false, true, 1, 7n, 0, -1, 0.5, '7', 1n << 53n, Number.MAX_SAFE_INTEGER]) {
				const sides = await both({ call }, ROOM, 'event', () => seq);
				expect(sides.mock, member + ' seq ' + String(seq)).toEqual(sides.adapter);
			}
		}
	});

	it('reports resolved wire batch entries in original order after the batch commits', async () => {
		const exercise = (p) => {
			const seen = [];
			const result = p.publishWireBatch(ROOM, 'batch-commit', [
				{ data: 'a', seq: 4n }, { data: 'b', seq: null }, { data: 'c' }
			], codec, { seq: false, onCommit(entry) { seen.push(entry); } });
			return { result, seen };
		};
		const expected = { result: true, seen: [
			{ index: 0, data: 'a', seq: 4, relayed: false }, { index: 1, data: 'b', seq: false, relayed: false }, { index: 2, data: 'c', seq: undefined, relayed: false }
		] };
		const subscribedMock = mockPlatform();
		await subscribedMock.subscribe(mockWs(), ROOM);
		expect(exercise(subscribedMock)).toEqual(expected);
		expect(exercise(server.platform)).toEqual(expected);
		const emptyMock = mockPlatform();
		expect(exercise(emptyMock)).toEqual({ result: false, seen: expected.seen });
		const mock = mockPlatform();
		const real = mock.publishWire;
		const delivered = [];
		mock.publishWire = (...args) => {
			if (args[2] === 'b') throw new Error('delivery stopped');
			return real(...args);
		};
		try {
			mock.publishWireBatch(ROOM, 'batch-commit', [{ data: 'a' }, { data: 'b' }], codec, {
				onCommit(entry) { delivered.push(entry.index); throw new Error('hook stopped'); }
			});
			throw new Error('expected combined delivery and hook failure');
		} catch (error) {
			expect(error).toBeInstanceOf(AggregateError);
			expect(error.errors.map(e => e.message)).toEqual(['delivery stopped', 'hook stopped']);
		}
		expect(delivered).toEqual([0]);
	});

	it('matches open and closed socket operations and return values across platform members', async () => {
		const { WebSocket } = await import('ws');
		let real;
		let resolveClose;
		const close = new Promise((resolve) => { resolveClose = resolve; });
		const local = await createTestServer({ handler: { open(ws) { real = ws; }, close() { resolveClose(); } } });
		const wsClient = new WebSocket(local.wsUrl);
		wsClient.on('message', (raw, isBinary) => {
			if (isBinary) return;
			let frame;
			try { frame = JSON.parse(raw.toString()); } catch { return; }
			if (frame.type === 'request') wsClient.send(JSON.stringify({ type: 'reply', ref: frame.ref }));
		});
		try {
			await once(wsClient, 'open');
			const mock = mockWs();
			const platform = mockPlatform();
			async function sample(p, ws) {
				const observations = [];
				for (const fn of [
					() => ws.subscribe('checked'),
					() => ws.subscribe('checked'),
					() => ws.getBufferedAmount(),
					() => ws.send('hi'),
					() => { let calls = 0; const result = ws.cork(() => { calls++; }); return [result === ws, calls]; },
					() => ws.unsubscribe('checked'),
					() => ws.unsubscribe('checked'),
					() => typeof ws.getUserData(),
					() => p.bufferedAmount(ws),
					() => p.unsubscribe(ws, 'unheld'),
					() => p.subscribe(ws, 'bad"topic'),
					() => p.subscribe(ws, 'room-sub'),
					() => p.subscribe(ws, 'room-sub'),
					() => p.subscribers('room-sub'),
					() => p.subscribers(5),
					() => p.publish('room-sub', 'x', 1),
					() => p.publish('empty-sub', 'x', 1),
					() => p.topic('room-sub').publish('x', 1),
					() => p.topic('empty-sub').publish('x', 1),
					() => p.publishWire('room-sub', 'x', 1, codec),
					() => p.publishWire('room-sub', 'x', 1, codec, { excludeWs: ws }),
					() => p.publishWire('room-sub', 'x', 1, codec, Object.create({ excludeWs: ws })),
					() => p.publishWireBatch('room-sub', 'x', [{ data: 1 }], codec),
					() => p.publishWireBatch('empty-sub', 'x', [{ data: 1 }], codec),
					() => p.batch([{ topic: 'room-sub', event: 'a', data: 1 }, { topic: 'empty-sub', event: 'b', data: 2 }]),
					() => p.publishBatched([{ topic: 'room-sub', event: 'a', data: 1 }]),
					() => p.publishGame(ws, 'room-sub', 'g', 1),
					() => p.requestTopic('room-sub', 'ping', { ok: true }),
					() => p.requestTopic('empty-sub', 'ping', { ok: true }),
					() => p.unsubscribe(ws, 'room-sub'),
					() => p.unsubscribe(ws, 'room-sub'),
					() => p.subscribers('room-sub'),
					() => p.grantPublish(ws, 'bad"topic'),
					() => p.checkSubscribe(ws, 'bad"topic'),
					() => p.checkSubscribe(ws, 'room-sub'),
					() => p.request(ws, 'ping', { ok: true }),
					() => p.request(ws, 'bad', 10n),
					() => p.send(ws, ROOM, 'x', 1),
					() => p.sendWire(ws, ROOM, 'x', 2, codec),
					() => p.sendWireBatch(ws, ROOM, 'x', [{ data: 1 }, { data: 2 }], codec),
					() => p.sendCoalesced(ws, { key: 'k', topic: ROOM, event: 'x', data: 3 }),
					() => p.sendCoalesced(ws, { key: 'bad', topic: ROOM, event: 'x', data: Symbol('no JSON') })
				]) {
					observations.push(await outcomeOf(fn));
				}
				return observations;
			}
			// What the adapter answers differently on a closed socket since it has
			// prepareSend: two reads name themselves, and a grant is refused.
			async function sampleRevised(p, ws) {
				const observations = [];
				for (const fn of [
					() => ws.isSubscribed('checked'),
					() => ws.getTopics().includes('checked'),
					() => p.grantPublish(ws, 'room-sub'),
					() => p.publishGrant(ws),
					() => p.revokePublish(ws),
					() => p.revokePublish(ws)
				]) observations.push(await outcomeOf(fn));
				return observations;
			}
			const revised = Object.hasOwn(TEST_PLATFORM_CONTRACT.members, 'prepareSend');
			// The topics an observer check answers for, and the aborts it counts.
			async function observe(p, ws) {
				const before = p.closedWsAborts;
				const verdicts = [];
				for (const topic of ['held-before-close', 'unheld']) verdicts.push(await p.checkSubscribe(ws, topic, { requireGrant: true }));
				return { verdicts, aborts: p.closedWsAborts - before };
			}
			expect(await sample(platform, mock)).toEqual(await sample(local.platform, real));
			expect(await sampleRevised(platform, mock)).toEqual(await sampleRevised(local.platform, real));
			// Without a codec the mock refuses every wire call. Older adapters
			// refuse only those that come to read it.
			for (const call of [
				p => p.publishWire('room-sub', 'x', 1, null),
				p => p.publishWireBatch('room-sub', 'x', [], null),
				p => p.publishWireBatch('room-sub', 'x', [{ data: 1 }], null),
				(p, ws) => p.sendWire(ws, ROOM, 'x', 2, null),
				(p, ws) => p.sendWireBatch(ws, ROOM, 'x', [{ data: 1 }], null)
			]) {
				const refused = await outcomeOf(() => call(platform, mock));
				expect(refused).toMatchObject({ ended: 'threw', type: 'TypeError' });
				const answered = await outcomeOf(() => call(local.platform, real));
				if (revised) expect(answered).toEqual(refused);
			}
			// Subscribe a topic before closing to test closed-socket held vs unheld branches.
			expect(await outcomeOf(() => platform.subscribe(mock, 'held-before-close'))).toEqual(
				await outcomeOf(() => local.platform.subscribe(real, 'held-before-close'))
			);
			expect(await observe(platform, mock)).toEqual(await observe(local.platform, real));
			wsClient.close();
			await close;
			mock.close();
			// A refused first payload reaches serialization. Only a transport
			// abort arms the socket's pending drain and defers later calls.
			const invalid = (p, ws) => p.sendCoalesced(ws, { key: 'first', topic: ROOM, event: 'x', data: Symbol('invalid') });
			expect(await outcomeOf(() => invalid(platform, mock))).toEqual(await outcomeOf(() => invalid(local.platform, real)));
			expect(await sample(platform, mock)).toEqual(await sample(local.platform, real));
			if (revised) expect(await sampleRevised(platform, mock)).toEqual(await sampleRevised(local.platform, real));
			expect(await outcomeOf(() => platform.subscribe(mock, 'held-before-close'))).toEqual(
				await outcomeOf(() => local.platform.subscribe(real, 'held-before-close'))
			);
			expect(await outcomeOf(() => platform.unsubscribe(mock, 'held-before-close'))).toEqual(
				await outcomeOf(() => local.platform.unsubscribe(real, 'held-before-close'))
			);
			expect(platform.closedWsAborts).toBe(local.platform.closedWsAborts);
			// The mock refuses an observer check on a closed socket and counts it.
			// Adapters without `ready` answer from the topics the socket held.
			const refused = { verdicts: ['FORBIDDEN', 'FORBIDDEN'], aborts: 2 };
			expect(await observe(platform, mock)).toEqual(refused);
			expect([refused, { verdicts: [null, null], aborts: 0 }]).toContainEqual(await observe(local.platform, real));
			platform.authorizeWireSubscribe('strict');
			local.platform.authorizeWireSubscribe('strict');
			expect(await observe(platform, mock)).toEqual(refused);
			expect([refused, { verdicts: [null, 'FORBIDDEN'], aborts: 0 }]).toContainEqual(await observe(local.platform, real));
			// Open sample recorded 4 sends (send + sendWire + 2 in sendWireBatch);
			// closed sample added none. Open sample recorded 2 requests (requestTopic + request); closed added none.
			expect(platform.sent).toHaveLength(4);
			expect(platform.sentCoalesced).toHaveLength(1);
			expect(platform.requested).toHaveLength(2);
		} finally { wsClient.close(); await local.close(); }
	});

	it.runIf(Object.hasOwn(TEST_PLATFORM_CONTRACT.members, 'prepareSend'))('reads only the prepared send options once and checks them in order', async () => {
		const mock = mockPlatform();
		for (const wire of [null, codec]) {
			for (const epoch of [undefined, null, 0, 0xffffffff, -1, 0x100000000, 1.5, '1', false, 1n, NaN]) {
				async function sample(platform) {
					const reads = [];
					const options = {
						get seq() { reads.push('seq'); return 7; },
						get epoch() { reads.push('epoch'); return epoch; },
						get compress() { reads.push('compress'); return true; },
						get unused() { throw new Error('unexpected option'); }
					};
					const outcome = await outcomeOf(() => typeof platform.prepareSend(ROOM, 'x', 1, wire, options));
					return { reads, outcome };
				}
				expect(await sample(mock)).toEqual(await sample(server.platform));
			}
		}
	});

	it.runIf(Object.hasOwn(TEST_PLATFORM_CONTRACT.members, 'prepareSend'))('refuses the codec versions the adapter refuses, wherever a codec is given', async () => {
		const calls = {
			registerWireCodec: (p, ws, wire) => p.registerWireCodec(wire),
			'registerWireCodec with a prefix': (p, ws, wire) => p.registerWireCodec('version:', wire),
			publishWire: (p, ws, wire) => p.publishWire('version:a', 'x', 1, wire),
			publishWireBatch: (p, ws, wire) => p.publishWireBatch('version:a', 'x', [{ data: 1 }], wire),
			sendWire: (p, ws, wire) => p.sendWire(ws, 'version:a', 'x', 1, wire),
			sendWireBatch: (p, ws, wire) => p.sendWireBatch(ws, 'version:a', 'x', [{ data: 1 }], wire),
			deliverReceived: (p, ws, wire) => p.deliverReceived('version:a', 'x', 1, { wire }),
			prepareSend: (p, ws, wire) => p.prepareSend('version:a', 'x', 1, wire)(ws)
		};
		const [mock, peer] = [mockPlatform(), mockWs()];
		for (const [name, call] of Object.entries(calls)) {
			for (const schemaVersion of [undefined, null, 0, 1, 127, 128, 255, -1, 1.5, NaN, false, '1']) {
				const wire = { capability: 'version.codec', schemaVersion, encode: () => null };
				const adapter = await outcomeOf(() => call(server.platform, serverWs, wire));
				expect(await outcomeOf(() => call(mock, peer, wire)), name + ' ' + String(schemaVersion)).toEqual(adapter);
			}
		}
	});

	it('captures the batch sequence and callback before reading the next options getter', () => {
		for (const target of [server.platform, mockPlatform()]) {
			const seen = [];
			const options = { seq: 17, relay: false, onCommit: receipt => seen.push(receipt.seq) };
			target.batch([
				{ topic: 'snapshot', event: 'first', data: 1, options },
				{ topic: 'snapshot', event: 'second', data: 2, get options() {
					options.seq = 0;
					options.onCommit = () => seen.push('replacement');
					return undefined;
				} }
			]);
			expect(seen).toEqual([17]);
		}
	});

	it.each(['batch', 'publishBatched'])('retains caller %s options and matches adapter getter-seq validation', async (method) => {
		const p = mockPlatform();
		const validOptions = { seq: 17, relay: false, annotation: Symbol('caller') };
		p[method]([{ topic: ROOM, event: 'record', data: 1, options: validOptions }]);
		expect(p.published).toHaveLength(1);
		expect(p.published[0].options).toBe(validOptions);
		expect(p.published[0].options.annotation).toBe(validOptions.annotation);

		const runGetter = async (target) => {
			let reads = 0;
			const opts = { get seq() { return ++reads === 1 ? 17 : 0; }, relay: false };
			const outcome = await outcomeOf(() => target[method]([{ topic: 'getter-seq-' + method, event: 'record', data: 1, options: opts }]));
			return { outcome, reads };
		};
		expect(await runGetter(mockPlatform())).toEqual(await runGetter(server.platform));
	});

	it('preflights the full publishBatched batch before recording its first entry', () => {
		const mock = mockPlatform();
		expect(() => mock.publishBatched([
			{ topic: ROOM, event: 'first', data: 1 },
			{ topic: ROOM, event: 'refused', data: { toJSON() { throw new Error('tail refused'); } } }
		])).toThrow('tail refused');
		expect(mock.published).toHaveLength(0);
		expect(mock.publishedBatches).toHaveLength(0);
	});

});

describe('mockPlatform and the adapter test platform contract', () => {
	it.each(['worker', 'connection'])('provides every declared member with its declared kind (%s context)', (context) => {
		expect(() => assertPlatformContract(mockPlatform(), TEST_PLATFORM_CONTRACT, { context })).not.toThrow();
	});

	it.each(['send', 'checkSubscribe'])('discovers tracked subscriptions from %s before the socket closes', async method => {
		const platform = mockPlatform(), ws = mockWs();
		trackedSubscribe(ws, ROOM);
		if (method === 'send') platform.send(ws, ROOM, 'hi', 1);
		else await platform.checkSubscribe(ws, ROOM);
		expect(platform.subscribers(ROOM)).toBe(1);
		ws.close();
		expect(platform.subscribers(ROOM)).toBe(0);
		expect(() => ws.send('late')).toThrow('closed');
	});

	it('keeps socket membership when clearing recorded calls', async () => {
		const seeded = mockWs();
		const granted = mockWs();
		const platform = mockPlatform({ sockets: [seeded] });
		trackedSubscribe(seeded, ROOM);
		await platform.subscribe(granted, ROOM);
		platform.reset();
		expect(platform.subscribed).toEqual([]);
		expect(platform.subscribers(ROOM)).toBe(2);
		const visited = [];
		platform.forEachSubscriber(ROOM, ws => visited.push(ws));
		expect(visited).toEqual([seeded, granted]);
		expect(platform.sendTo(() => true, ROOM, 'event', 1)).toBe(2);
	});
});

describe('mockWs', () => {
	it.each(['direct', 'tracked'])('calls unsubscribe once on a %s leave of a tracked topic', how => {
		const ws = mockWs();
		const left = [], calls = [];
		const stop = observeSubscriptionRemovals(ws, topic => left.push(topic));
		const unsubscribe = ws.unsubscribe;
		ws.unsubscribe = function (topic) {
			calls.push(topic);
			return unsubscribe.call(this, topic);
		};
		try {
			expect(trackedSubscribe(ws, 'room')).toBe(true);
			if (how === 'direct') expect(ws.unsubscribe('room')).toBe(true);
			else expect(trackedUnsubscribe(ws, 'room')).toBe(true);
			expect(calls).toEqual(['room']);
			expect(left).toEqual(['room']);
			expect(ws.isSubscribed('room')).toBe(false);
		} finally { stop(); }
	});

	it('joins by name and accepts bytes when checking or leaving a topic', () => {
		const ws = mockWs();
		const room = Buffer.from('room');
		expect(() => ws.subscribe(room)).toThrow(TypeError);
		expect(ws.subscribe('room')).toBe(true);
		expect(ws.isSubscribed(room)).toBe(true);
		expect(ws.getTopics()).toEqual(['room']);
		expect(ws.unsubscribe(Uint8Array.from(room).buffer)).toBe(true);
		expect(ws.ping()).toBe(1);
		expect(ws.sendFirstFragment('a')).toBe(1);
		expect(ws.sendFragment('b')).toBe(1);
		expect(ws.sendLastFragment('c')).toBe(1);
		expect(ws.publish('room', 'data')).toBe(false);
		expect([...new Uint8Array(ws.getRemoteAddress())]).toEqual([127, 0, 0, 1]);
		expect(new TextDecoder().decode(ws.getRemoteAddressAsText())).toBe('127.0.0.1');
		expect(ws.getRemotePort()).toBe(0);
		ws.end(1000);
		expect(ws._closed).toBe(true);
		expect(() => ws.send('after end')).toThrow('Invalid access');
	});

	it('closes once and refuses invalid close requests, open or closed', () => {
		for (const first of ['end', 'close', null]) {
			const ws = mockWs();
			if (first) ws[first]();
			for (const [code, reason] of [[99], [1005], [1006], [1015], [2999], [5000], [4001.5], ['4001'], [null], [undefined, 'why'], [undefined, Buffer.from('why')], [4001, 7], [4001, {}], [4001, Uint8Array.of(0xff)]]) {
				expect(() => ws.end(code, reason), String([code, reason])).toThrow(TypeError);
			}
			expect(ws._closed).toBe(first !== null);
			for (const args of [[4401, 'session over'], [], [undefined, ''], [1000, null], [3000, Buffer.from('why')], [4999, new TextEncoder().encode('why').buffer]]) {
				expect(ws.end(...args)).toBeUndefined();
				expect(ws._closed).toBe(true);
			}
			expect(ws.close()).toBeUndefined();
			expect(() => ws.send('late')).toThrow('Invalid access of closed uWS.WebSocket');
		}
	});

	it('throws the uWS closed-socket error on every other socket member while keeping getUserData()', () => {
		const ws = mockWs({ userId: 'u1' });
		ws.subscribe('room');
		ws.close();
		const CLOSED = 'Invalid access of closed uWS.WebSocket/SSLWebSocket.';
		expect(() => ws.subscribe('other')).toThrow(CLOSED);
		expect(() => ws.subscribe(Uint8Array.of(97))).toThrow('Invalid WebSocket subscription topic');
		expect(() => ws.unsubscribe('room')).toThrow(CLOSED);
		expect(() => ws.isSubscribed('room')).toThrow('ws.isSubscribed() was called after the connection closed.');
		expect(() => ws.getTopics()).toThrow('ws.getTopics() was called after the connection closed.');
		expect(() => ws.send('hi')).toThrow(CLOSED);
		for (const method of [
			'ping', 'publish', 'sendFirstFragment', 'sendFragment', 'sendLastFragment',
			'getRemoteAddress', 'getRemoteAddressAsText', 'getRemotePort'
		]) expect(() => ws[method]()).toThrow(CLOSED);
		expect(() => ws.cork(() => {})).toThrow(CLOSED);
		expect(() => ws.getBufferedAmount()).toThrow(CLOSED);
		expect(ws.getUserData()).toMatchObject({ userId: 'u1' });
		expect(ws._closed).toBe(true);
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

describe('mockPlatform.observeDelivery', () => {
	it('keeps one observer until it is removed, as the adapter does', () => {
		const p = mockPlatform();
		const observer = () => {};
		const stop = p.observeDelivery(observer);
		expect(p.deliveryObserver).toBe(observer);
		expect(() => p.observeDelivery(() => {})).toThrow(new Error('A delivery observer is already installed'));
		p.publish('room', 'x', 1);
		stop();
		expect(p.deliveryObserver).toBeNull();
		// An earlier installation cannot remove a later one, also of the same function.
		p.observeDelivery(observer);
		stop();
		expect(p.deliveryObserver).toBe(observer);
		p.reset();
		expect(p.deliveryObserver).toBeNull();
		expect(() => p.observeDelivery()).toThrow(new TypeError('observeDelivery requires a function'));
	});
});

describe('mockPlatform.prepareSend', () => {
	it('records each send as send() and sendWire() do and serializes the value for the first one only', () => {
		const p = mockPlatform();
		const [first, second, closed] = [mockWs(), mockWs(), mockWs()];
		closed.close();
		let runs = 0;
		const data = { toJSON() { runs++; return { id: 1 }; } };
		for (const [wire, options] of [[undefined, undefined], [undefined, { seq: 7 }], [codec, undefined], [codec, { seq: 8, compress: true }]]) {
			p.reset();
			for (const ws of [first, second]) wire ? p.sendWire(ws, 'room', 'x', data, wire, options) : p.send(ws, 'room', 'x', data, options);
			const expected = p.sent.slice();
			p.reset();
			runs = 0;
			const send = p.prepareSend('room', 'x', data, wire, options);
			expect(runs).toBe(0);
			expect([send(first), send(second), send(closed)]).toEqual([1, 1, 2]);
			expect(runs).toBe(1);
			expect(p.sent).toEqual(expected);
		}
	});

	it('keeps inherited and non-enumerable options as they were at preparation', () => {
		const p = mockPlatform();
		const options = Object.create({ seq: 5n, compress: true });
		Object.defineProperty(options, 'epoch', { value: 0, writable: true });
		const send = p.prepareSend(ROOM, 'x', 1, codec, options);
		options.epoch = 9;
		options.seq = 10n;
		options.compress = false;
		send(mockWs());
		send(mockWs());
		expect(p.sent.map((entry) => entry.options)).toEqual(Array(2).fill({ seq: 5n, epoch: 0, compress: true }));
		expect(() => p.prepareSend(ROOM, 'x', 1, null, { epoch: -1 })).toThrow(/send epoch/);
	});

	it('refuses its options when it is called and the value with the first send', () => {
		const p = mockPlatform();
		expect(() => p.prepareSend('room', 'x', 1, null, { seq: true })).toThrow(TypeError);
		expect(() => p.prepareSend('room', 'x', 1, { ...codec, schemaVersion: 128 })).toThrow(RangeError);
		const send = p.prepareSend('room', 'x', 1n);
		expect(() => send(mockWs())).toThrow(TypeError);
		expect(p.sent).toEqual([]);
	});
});

describe('mockPlatform topic and event names', () => {
	it('checks batch destinations before reading any options or data or committing a prefix', () => {
		const p = mockPlatform();
		const first = {
			topic: 'room', event: 'first',
			get options() { throw new Error('read options too soon'); },
			get data() { throw new Error('read data too soon'); }
		};
		expect(() => p.batch({ length: 1 })).toThrow(/requires messages to be an array/);
		for (const tail of [null, { topic: 'room' }, { topic: 1, event: 'bad' }]) {
			expect(() => p.batch([first, tail])).toThrow(/messages\[1\].*string topic and event/);
		}
		const sparse = [first];
		sparse.length = 2;
		expect(() => p.batch(sparse)).toThrow(/messages\[1\]/);
		expect(p.published).toEqual([]);
	});

	it('uses each batch destination and payload once, including in the commit receipt', () => {
		const p = mockPlatform();
		let topics = 0, events = 0, bodies = 0;
		const receipts = [];
		p.batch([{
			get topic() { return ++topics === 1 ? 'room' : null; },
			get event() { return ++events === 1 ? 'event' : null; },
			get data() { return ++bodies; }
		}], { onCommit: receipt => receipts.push(receipt) });
		expect([topics, events, bodies]).toEqual([1, 1, 1]);
		expect(p.published[0]).toMatchObject({ topic: 'room', event: 'event', data: 1 });
		expect(receipts).toMatchObject([{ index: 0, topic: 'room', event: 'event', data: 1 }]);
	});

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
	])('%s refuses what the adapter cannot frame and records nothing', (member, call) => {
		const p = mockPlatform();
		const nameError = new TypeError(member === 'batch' ? batchShapeError(0) : 'Topic/event names must be strings.');
		const topicError = member === 'publishWire' ? new Error('Text and data can only be passed by String, ArrayBuffer or ArrayBufferView.') : nameError;
		expect(() => call(p, 5, 'event')).toThrow(topicError);
		expect(() => call(p, 'topic', undefined)).toThrow(nameError);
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
		expect(p.published.map(entry => entry.event)).toEqual(['move']);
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

describe('mockPlatform wire recording', () => {
	it('validates a separate call from inside a publishWire spy', () => {
		const method = 'publishWire';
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
		p.publishWireBatch('room', 'move', [{ data }], { capability: 'spy.codec', schemaVersion: 1, encode: () => null });
		expect(serialized).toBe(1);
		expect(p.published).toHaveLength(1);
	});

	it('records wire sends independently of publish spies and serializes each value once', async () => {
		const p = mockPlatform();
		await p.subscribe(mockWs(), 'room');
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
		expect(calls).toEqual([]);
		expect(value.runs).toBe(2);
		expect(p.published.map((m) => m.data)).toEqual([value, value, 2]);
		expect(() => p.publish('room', 'move', 10n)).toThrow();
	});
});
