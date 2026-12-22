// What a bus carries of a publish's seq choice, on a single worker (the
// multi-worker side is test/shared/cluster-sequence-authority.test.js). An
// authoritative number crosses as `s` so every instance stamps the same seq;
// `seq: false` crosses as `s: false` so the frame stays without one
// everywhere; anything else carries nothing and each instance stamps its own
// counter, as before. Null disables sequencing and bigint authorities cross
// as numbers. On one worker the local publish gets
// the caller's options untouched.

import { describe, it, expect } from 'vitest';
import { createTestServer } from 'svelte-adapter-uws/testing';
import { TEST_PLATFORM_CONTRACT } from 'svelte-adapter-uws/platform-contract';
import { mockRedisClient } from '../../src/testing/mock-redis.js';
import { mockPlatform, mockPlatformContractWithout } from '../helpers/mock-platform.js';
import { createPubSubBus } from '../../src/redis/pubsub.js';
import { createShardedBus } from '../../src/redis/sharded-pubsub.js';
import { createReplay } from '../../src/postgres/replay.js';
import { mockPgClient } from '../helpers/mock-pg.js';
import { numberedReplayOptions } from '../../src/shared/replay-sequence.js';
import { MULTI_WORKER_RUNTIME, carriedSeq, receivedSeq, relayEntry } from '../../src/shared/sequence-authority.js';

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function until(check, timeoutMs = 2000) {
	const start = Date.now();
	while (!check()) {
		if (Date.now() - start > timeoutMs) throw new Error('condition never held');
		await sleep(5);
	}
}

function wirePlatform() {
	const p = mockPlatform();
	p.publishedWire = [];
	p.publishWire = (topic, event, data, wire, options) => {
		p.publishedWire.push({ topic, event, data, wire, options });
		return true;
	};
	p.registerWireCodec = () => {};
	return p;
}

const sharedCodec = {
	capability: 'test.shared:1',
	schemaVersion: 1,
	shared: true,
	encode: (event, data) => new TextEncoder().encode(JSON.stringify({ event, data }))
};

it('runs on a single worker', () => {
	expect(MULTI_WORKER_RUNTIME).toBe(false);
});

describe('carriedSeq and receivedSeq', () => {
	it('carry an authority as a number, seq: false as false, and anything else as nothing', () => {
		expect(carriedSeq(9)).toBe(9);
		expect(carriedSeq(false)).toBe(false);
		expect(carriedSeq(9n)).toBe(9);
		expect(carriedSeq(null)).toBe(false);
		for (const seq of [true, undefined, '9']) expect(carriedSeq(seq), String(seq)).toBeUndefined();
	});

	it('take a positive safe integer or false, and leave anything else to the counter', () => {
		expect(receivedSeq(9)).toBe(9);
		expect(receivedSeq(false)).toBe(false);
		for (const s of [undefined, null, true, 0, -1, 1.5, NaN, Infinity, 2 ** 60, '7', {}]) {
			expect(receivedSeq(s), String(s)).toBeUndefined();
		}
	});
});

it('relays a stored event without a marker and marks an epoch the application set', () => {
	const wire = options => JSON.parse(JSON.stringify(relayEntry({ topic: 't', event: 'e', data: 1, options })));
	const plain = { topic: 't', event: 'e', data: 1 };
	expect(wire(undefined)).toEqual(plain);
	expect(wire(numberedReplayOptions(5, 7))).toEqual({ ...plain, s: 5, epoch: 7 });
	expect(wire({ seq: 5, epoch: 7 })).toEqual({ ...plain, s: 5, epoch: 7, r: 0 });
});

const BUSES = [
	['pubsub bus', (client, options) => createPubSubBus(client, { platformContract: TEST_PLATFORM_CONTRACT, ...options }), async () => {},
		(client, envelope) => client.redis.publish('uws:pubsub', JSON.stringify(envelope))],
	['sharded bus', (client, options) => createShardedBus(client, { platformContract: TEST_PLATFORM_CONTRACT, ...options }), async (bus, topic) => { await bus.follow(topic); },
		(client, envelope) => client.redis.spublish('uws:sharded:chat', JSON.stringify(envelope))]
];

// Each bus with and without a tracing provider: wrap() picks the traced or the
// untraced publish paths once, from the platform it wraps.
describe.each(BUSES.flatMap(([name, ...rest]) => [[name, ...rest, false], [name + ', traced', ...rest, true]]))('the %s on a single worker', (_name, createBus, follow, inject, traced) => {
	async function pair(prefix, makePlatform = mockPlatform, peerOptions = {}, senderOptions = {}) {
		const client = mockRedisClient(prefix);
		const busA = createBus(client, senderOptions);
		const busB = createBus(client, peerOptions);
		const a = makePlatform();
		const b = makePlatform();
		if (peerOptions.platformContract && !peerOptions.platformContract.members.publishBatched) delete b.publishBatched;
		a.trace.enabled = traced;
		b.trace.enabled = traced;
		await busA.activate(a);
		await busB.activate(b);
		await follow(busB, 'chat');
		return { client, busA, busB, a, b, wrapped: busA.wrap(a), close: async () => { await busA.deactivate(); await busB.deactivate(); } };
	}

	it.each([
		['no options', undefined, { relay: false }],
		['seq: true', { seq: true }, { relay: false }],
		['seq: false', { seq: false }, { relay: false, seq: false }],
		['seq: null', { seq: null }, { relay: false, seq: false }],
		['seq: 12', { seq: 12 }, { relay: false, seq: 12 }],
		['seq: 12n', { seq: 12n }, { relay: false, seq: 12 }],
		['compress: false', { compress: false }, { relay: false, compress: false }],
		['compress: true', { compress: true }, { relay: false, compress: true }],
		['jitterMs and seq', { seq: false, jitterMs: 40 }, { relay: false, seq: false, jitterMs: 40 }]
	])('a publish with %s reaches the peer with the same seq choice', async (_label, options, delivered) => {
		const { b, a, wrapped, close } = await pair('bs1:');
		try {
			wrapped.publish('chat', 'msg', 1, options);
			await until(() => b.published.length === 1);
		} finally {
			await close();
		}
		// One worker: the caller's own options object, unchanged.
		expect(a.published[0].options).toBe(options);
		expect(b.published[0].options).toEqual(delivered);
	});

	it(traced ? 'runs the traced publish paths' : 'runs the untraced publish paths', async () => {
		const { a, wrapped, close } = await pair('bs0:');
		try {
			wrapped.publish('chat', 'one', 1, { seq: false });
		} finally {
			await close();
		}
		expect(a.traceOperations.length > 0).toBe(traced);
	});

	it('recognizes a replay publish and a stored batch without changing unrelated generations', async () => {
		const { b, busB, wrapped, close } = await pair('peer-epochs:');
		const store = createReplay(mockPgClient(), { cleanupInterval: 0, ttlSeconds: 60 });
		const peer = busB.wrap(b);
		const native = b.bumpTopicEpoch('other');
		try {
			await follow(busB, 'notes');
			await store.publish(wrapped, 'chat', 'change', 1);
			await store.publishBatch(wrapped, [1, 2].map(data => ({ topic: 'notes', event: 'change', data })));
			await until(() => b.published.length === 3);
			expect(b.topicEpoch('chat')).toBeUndefined();
			expect(b.topicEpoch('notes')).toBeUndefined();
			expect([b.topicEpoch('other'), peer.topicEpoch('other')]).toEqual([native, native]);
			for (const frame of b.published) expect(frame.options).not.toHaveProperty('r');
		} finally {
			store.destroy();
			await close();
		}
	});

	it('keeps the generation of a topic whose epoch the application set in a batch with stored events', async () => {
		const { b, busB, wrapped, close } = await pair('mixed-epochs:');
		const native = [b.bumpTopicEpoch('own'), b.bumpTopicEpoch('plain')];
		try {
			for (const topic of ['own', 'plain', 'late']) await follow(busB, topic);
			const message = (topic, options) => ({ topic, event: 'change', data: 1, options });
			wrapped.publishBatched([message('chat', numberedReplayOptions(1, 9)), message('own', { seq: 1, epoch: 9 }), message('chat', numberedReplayOptions(2, 9))]);
			wrapped.publishBatched([message('late', numberedReplayOptions(1, 9)), message('plain'), message('late', numberedReplayOptions(2, 9))]);
			await until(() => b.published.length === 6);
			expect(['chat', 'late'].map(topic => b.topicEpoch(topic))).toEqual([undefined, undefined]);
			expect(['own', 'plain'].map(topic => b.topicEpoch(topic))).toEqual(native);
		} finally { await close(); }
	});

	it('recognizes a replay topic again after the bus moved to another platform', async () => {
		const { b, busB, wrapped, close } = await pair('moved-epochs:');
		const next = mockPlatform();
		next.trace.enabled = traced;
		next.bumpTopicEpoch('chat');
		try {
			wrapped.publish('chat', 'change', 1, numberedReplayOptions(1, 9));
			await until(() => b.published.length === 1);
			await busB.activate(next);
			wrapped.publish('chat', 'change', 2, numberedReplayOptions(2, 9));
			await until(() => next.published.length === 1);
			expect(next.topicEpoch('chat')).toBeUndefined();
		} finally { await close(); }
	});

	it('ignores a peer epoch without a valid sequence and one the application set', async () => {
		const { b, client, wrapped, close } = await pair('invalid-epochs:');
		const native = b.bumpTopicEpoch('chat');
		const message = { topic: 'chat', event: 'change', data: 1, s: 1, epoch: 0 };
		try {
			// Application publish options cannot declare a stored write.
			wrapped.publish('chat', 'change', 1, { seq: 1, epoch: 0 });
			await inject(client, { instanceId: 'peer', ...message, epoch: -1 });
			await inject(client, { instanceId: 'peer', ...message, s: false });
			await inject(client, { instanceId: 'peer', ...message, r: 0 });
			await inject(client, { instanceId: 'peer', batch: [{ ...message, s: 0 }, { ...message, epoch: 0x100000000 }] });
			await inject(client, { instanceId: 'peer', batch: [{ ...message, r: 0 }, { ...message, epoch: undefined }] });
			await until(() => b.published.length === 8);
			expect(b.topicEpoch('chat')).toBe(native);
			await inject(client, { instanceId: 'peer', ...message });
			await until(() => b.published.length === 9);
			expect(b.topicEpoch('chat')).toBeUndefined();
		} finally { await close(); }
	});

	it('takes the seq choice per entry from a batch and a wire-batched publish', async () => {
		const { a, b, wrapped, close } = await pair('bs2:');
		const batched = [
			{ topic: 'chat', event: 'a', data: 1, options: { seq: false } },
			{ topic: 'chat', event: 'b', data: 2, options: { seq: 5, jitterMs: 30 } },
			{ topic: 'chat', event: 'c', data: 3 }
		];
		try {
			wrapped.publishBatched(batched);
			wrapped.batch([{ topic: 'chat', event: 'd', data: 4, options: { seq: 6 } }]);
			await until(() => b.published.length === 4);
		} finally {
			await close();
		}
		expect(a.publishedBatches[0].messages).toBe(batched);
		expect(Object.fromEntries(b.published.map((f) => [f.event, f.options]))).toEqual({
			a: { relay: false, seq: false },
			b: { relay: false, seq: 5, jitterMs: 30 },
			c: { relay: false },
			d: { relay: false, seq: 6 }
		});
	});

	it.each([undefined, { compress: false }, { compress: true }])('carries batch compression %j to local and peer platforms', async (options) => {
		const { a, b, wrapped, close } = await pair('batch-compression:');
		try {
			wrapped.publishBatched([
				{ topic: 'chat', event: 'msg', data: 1 },
				{ topic: 'chat', event: 'msg', data: 2 }
			], options);
			await until(() => b.publishedBatches.length === 1);
			expect(a.publishedBatches[0].options).toBe(options);
			expect(b.publishedBatches[0].options).toEqual(options?.compress ? { compress: true } : undefined);
			wrapped.publishBatched([{ topic: 'chat', event: 'solo', data: 3 }], options);
			await until(() => b.published.length === 3);
			expect(b.published[2].options).toEqual({ relay: false, compress: options?.compress === true });
			wrapped.publishBatched([{ topic: 'chat', event: 'local', data: 4, options: { relay: false } }], options);
			expect(a.publishedBatches[2].options).toBe(options);
		} finally {
			await close();
		}
	});

	it.each([undefined, { compress: false }, { compress: true }])('keeps compression %j when a peer falls back from a batch to individual publishes', async options => {
		const { b, wrapped, close } = await pair('batch-compression-fallback:', mockPlatform, { platformContract: mockPlatformContractWithout('publishBatched', 'deliverReceivedBatch') });
		try {
			wrapped.publishBatched([{ topic: 'chat', event: 'msg', data: 1, options: { seq: false } }], options);
			await until(() => b.published.length === 1);
			expect(b.published[0].options).toEqual({ relay: false, seq: false, compress: options?.compress === true });
		} finally {
			await close();
		}
	});

	it('hands middleware below the bus the original data of an ordinary publish', async () => {
		const server = await createTestServer({ handler: {} });
		const { b, busA, close } = await pair('middleware-data:');
		const platform = Object.create(server.platform);
		Object.defineProperty(platform, 'trace', { value: mockPlatform().trace });
		platform.trace.enabled = traced;
		const seen = [];
		platform.publish = (topic, event, data, options) => {
			seen.push(data);
			return server.platform.publish(topic, event, data, options);
		};
		const note = { kind: 'note', tags: ['a'] };
		try {
			const wrapped = busA.wrap(platform);
			wrapped.publish('chat', 'one', note);
			wrapped.publish('chat', 'two', note.tags);
			await until(() => b.published.length === 2);
			expect(seen[0]).toBe(note);
			expect(seen[1]).toBe(note.tags);
			expect(b.published.map(entry => entry.data)).toEqual([note, ['a']]);
		} finally { await close(); await server.close(); }
	});

	it.each([false, true])('resolves exact observer inputs across nested publishes (outer commit callback: %s)', async committed => {
		const server = await createTestServer({ handler: {} });
		const { b, busA, close } = await pair('observer-input:');
		const platform = Object.create(server.platform);
		Object.defineProperty(platform, 'trace', { value: mockPlatform().trace });
		platform.trace.enabled = traced;
		const seen = [], commits = [], projections = [];
		const payload = count => Object.freeze({ count, toJSON() {
			projections.push(count);
			return { wire: count };
		} });
		const outer = payload(1), inner = payload(2);
		const wrapped = busA.wrap(platform);
		const nest = () => wrapped.publish('chat', 'inner', inner, { onCommit() { commits.push('inner'); } });
		platform.publish = (topic, event, data, options) => {
			const logical = busA.resolvePublishData(data);
			const result = server.platform.publish(topic, event, data, options);
			if (event === 'outer' && !committed) nest();
			seen.push([logical, busA.resolvePublishData(data)]);
			return result;
		};
		try {
			const foreign = { get toJSON() { throw new Error('unexpected projection'); } };
			for (const value of [foreign, null, undefined, 0, false, '']) expect(busA.resolvePublishData(value)).toBe(value);
			wrapped.publish('chat', 'outer', outer, committed ? { onCommit() { commits.push('outer'); nest(); } } : undefined);
			expect(seen).toHaveLength(2);
			for (const value of seen[0]) expect(value).toBe(inner);
			for (const value of seen[1]) expect(value).toBe(outer);
			expect(commits).toEqual(committed ? ['outer', 'inner'] : ['inner']);
			await until(() => b.published.length === 2);
			// Only a commit callback shares one projection with the relay.
			expect(projections.filter(count => count === 2)).toEqual([2]);
			expect(projections.filter(count => count === 1)).toEqual(committed ? [1] : [1, 1]);
			expect(b.published.map(entry => entry.data.wire).sort()).toEqual([1, 2]);
		} finally { await close(); await server.close(); }
	});

	it('preserves a callable input and its single projection through batch middleware', async () => {
		const server = await createTestServer({ handler: {} });
		const { b, busA, close } = await pair('observer-batch:');
		const platform = Object.create(server.platform);
		Object.defineProperty(platform, 'trace', { value: mockPlatform().trace });
		platform.trace.enabled = traced;
		let reads = 0, received, committed;
		const data = Object.freeze(Object.assign(() => {}, { toJSON: () => ({ value: ++reads }) }));
		platform.batch = (entries, options) => {
			received = entries[0].data;
			return server.platform.batch(entries, options);
		};
		try {
			busA.wrap(platform).batch([{ topic: 'chat', event: 'one', data }], { onCommit(entry) { committed = entry.data; } });
			await until(() => b.published.length === 1);
			expect(busA.resolvePublishData(received)).toBe(data);
			expect(committed).toBe(data);
			expect(b.published[0].data).toEqual({ value: 1 });
			expect(reads).toBe(1);
		} finally { await close(); await server.close(); }
	});

	it.each([
		['publish', TEST_PLATFORM_CONTRACT.adapter],
		['publishWire', TEST_PLATFORM_CONTRACT.adapter],
		['publish', 'svelte-adapter-ws/testing'],
		['publish', 'svelte-adapter-bunserve/testing']
	])('keeps a committed %s relay on %s when its caller callback throws', async (lane, adapter) => {
		const server = await createTestServer({ handler: {} });
		const { b, busA, close } = await pair('single-receipts:', mockPlatform, {}, {
			platformContract: { ...TEST_PLATFORM_CONTRACT, adapter }
		});
		const platform = Object.create(server.platform);
		Object.defineProperty(platform, 'trace', { value: mockPlatform().trace });
		platform.trace.enabled = traced;
		const wrapped = busA.wrap(platform);
		const calls = [];
		const failure = new Error('test callback');
		const options = { seq: 12, epoch: 0, onCommit(receipt) { calls.push(receipt); throw failure; } };
		try {
			const args = lane === 'publish' ? [options] : [sharedCodec, options];
			expect(() => wrapped[lane]('chat', 'one', 42, ...args)).toThrow(failure);
			expect(calls).toEqual([{ seq: 12, relayed: false }]);
			await until(() => b.published.length === 1);
			expect(b.published[0]).toMatchObject({ event: 'one', data: 42, options: { seq: 12, epoch: 0 } });
		} finally { await close(); await server.close(); }
	});

	it.each(['batch', 'publishBatched'])('preserves %s delivery when its commit callback throws', async lane => {
		const server = await createTestServer({ handler: {} });
		const { b, busA, close } = await pair('batch-receipts:');
		const platform = Object.create(server.platform);
		Object.defineProperty(platform, 'trace', { value: mockPlatform().trace });
		platform.trace.enabled = traced;
		const wrapped = busA.wrap(platform);
		const calls = [];
		const failure = new Error('test callback');
		const entries = [
			{ topic: 'chat', event: 'one', data: 1, options: { seq: 5, epoch: 0, onCommit: receipt => calls.push(receipt.seq) } },
			{ topic: 'chat', event: 'local', data: 2, options: { relay: false, seq: false } },
			{ topic: 'chat', event: 'three', data: 3, options: { seq: 7, epoch: 4294967295 } }
		];
		try {
			expect(() => wrapped[lane](entries, { onCommit(entry) {
				calls.push(entry.event);
				if (entry.index === 0) throw failure;
			} })).toThrow(failure);
			expect(calls).toEqual([5, 'one', 'local', 'three']);
			await until(() => b.published.length === 2);
			expect(b.published.map(m => [m.event, m.options.seq, m.options.epoch])).toEqual([
				['one', 5, 0], ['three', 7, 4294967295]
			]);
		} finally { await close(); await server.close(); }
	});

	it('records the committed JSON value on both mock platforms for every receipt lane', async () => {
		const { a, b, wrapped, close } = await pair('mock-receipt-data:');
		const options = { onCommit() {} };
		try {
			const data = { value: 7 };
			wrapped.publish('chat', 'one', data, options);
			wrapped.publishWire('chat', 'two', data, sharedCodec, options);
			wrapped.batch([{ topic: 'chat', event: 'three', data }], options);
			data.value = 19;
			await until(() => b.published.length === 3);
			for (const platform of [a, b]) {
				expect(platform.published.map(item => item.data.value)).toEqual([7, 7, 7]);
			}
		} finally { await close(); }
	});

	it('keeps native validation and skips JSON lane serialization on egress refusal with receipts', async () => {
		const server = await createTestServer({ handler: {}, egress: { topic: { messages: 1 }, windowMs: 30000 } });
		const { b, busA, close } = await pair('refused-receipts:');
		const platform = Object.create(server.platform);
		Object.defineProperty(platform, 'trace', { value: mockPlatform().trace });
		platform.trace.enabled = traced;
		const wrapped = busA.wrap(platform);
		const calls = [];
		const opts = { onCommit: receipt => calls.push(receipt) };
		try {
			for (const lane of ['publish', 'batch', 'publishWire']) {
				let reads = 0;
				const data = { toJSON() { reads++; return undefined; } };
				const send = () => {
					if (lane === 'batch') return wrapped.batch([{ topic: lane, event: 'msg', data }], opts);
					if (lane === 'publishWire') return wrapped.publishWire(lane, 'msg', data, sharedCodec, opts);
					return wrapped.publish(lane, 'msg', data, opts);
				};
				expect(send).toThrow(/no JSON form/);
				expect(reads).toBe(1);
				server.platform.publish(lane, 'prime', null);
				expect(send()).toEqual(lane === 'batch' ? [false] : false);
				// A wire publish builds its relay JSON before the local call,
				// since a binary delivery may never serialize the value.
				expect(reads).toBe(lane === 'publishWire' ? 2 : 1);
			}
			expect(calls).toEqual([]);
			expect(b.published).toEqual([]);
		} finally { await close(); await server.close(); }
	});

	it.each(['batch', 'deferred batch', 'deferred publish', 'deferred publishWire'])(
		'keeps native and sibling data, topic and authority together for a %s receipt', async lane => {
			const { WebSocket } = await import('ws');
			let serverWs;
			const server = await createTestServer({ handler: { open(ws) { serverWs = ws; } } });
			const { b, busA, busB, close } = await pair('mutable-receipts:');
			const platform = Object.create(server.platform);
			Object.defineProperty(platform, 'trace', { value: mockPlatform().trace });
			platform.trace.enabled = traced;
			const wrapped = busA.wrap(platform);
			const client = new WebSocket(server.wsUrl);
			const local = [];
			client.on('message', raw => { local.push(JSON.parse(raw.toString())); });
			const data = { value: 7 };
			const second = { topic: 'chat', event: 'second', data, options: { seq: 2, epoch: 15 } };
			function mutate() {
				data.value = 19;
				second.topic = 'other';
				second.event = 'changed';
				second.data = { value: 99 };
				second.options.seq = 42;
				second.options.epoch = 96;
			}
			const commits = [];
			const encodes = [];
			const codec = { ...sharedCodec, encode(_event, input) { encodes.push([this, input]); return null; } };
			const batch = [
				{ topic: 'chat', event: 'first', data: 1, options: { seq: 1, onCommit: mutate } },
				second
			];
			try {
				await new Promise((resolve, reject) => { client.once('open', resolve); client.once('error', reject); });
				await until(() => Boolean(serverWs));
				if (lane === 'deferred publishWire') {
					wrapped.registerWireCodec(codec);
					client.send(JSON.stringify({ type: 'hello', caps: [codec.capability] }));
				}
				client.send(JSON.stringify({ type: 'subscribe', topic: 'chat', ref: 1 }));
				await until(() => local.some(m => m.type === 'subscribed' && m.topic === 'chat'));
				await follow(busB, 'other');
				if (lane === 'batch') {
					wrapped.batch(batch, { onCommit: r => commits.push(r.seq) });
				} else {
					server.platform.authorizeDelivery((_ws, ctx) => {
						if (ctx.event === 'outer') {
							if (lane === 'deferred batch') wrapped.batch(batch, { onCommit: r => commits.push(r.seq) });
							else {
								const options = { ...second.options, onCommit: r => commits.push(r.seq) };
								if (lane === 'deferred publishWire') wrapped.publishWire('chat', 'second', data, codec, options);
								else wrapped.publish('chat', 'second', data, options);
							}
							mutate();
						}
						return true;
					});
					server.platform.send(serverWs, 'chat', 'outer', null);
				}
				const batched = lane.endsWith('batch');
				await until(() => b.published.length === (batched ? 2 : 1) && local.some(m => m.event === 'second'));
				expect(commits).toEqual(batched ? [1, 2] : [2]);
				if (lane === 'deferred publishWire') {
					expect(encodes).toHaveLength(1);
					expect(encodes[0][0]).toBe(codec);
					expect(encodes[0][1]).toBe(data);
				}
				const firstCopy = local.find(m => m.event === 'second');
				expect(firstCopy).toMatchObject({ topic: 'chat', event: 'second', data: { value: lane === 'batch' ? 19 : 7 }, seq: 2 });
				expect(b.published.at(-1)).toMatchObject({
					topic: firstCopy.topic, event: firstCopy.event, data: firstCopy.data, options: { seq: firstCopy.seq, epoch: 15 }
				});
			} finally { client.terminate(); await close(); await server.close(); }
		}
	);

	it('preserves per-entry compression for ordinary batch publishes', async () => {
		const { b, wrapped, close } = await pair('batch-entry-compression:');
		try {
			wrapped.batch([false, true, undefined].map((compress, data) => ({ topic: 'chat', event: 'msg', data, options: { compress } })));
			await until(() => b.published.length === 3);
			expect(b.published.map(entry => entry.options)).toEqual([
				{ relay: false, compress: false }, { relay: false, compress: true }, { relay: false }
			]);
		} finally { await close(); }
	});

	it.each([false, true])('coalesces before relay filtering and shard routing (individual fallback=%s)', async fallback => {
		const { a, b, busB, wrapped, close } = await pair('batch-coalesce:', mockPlatform, fallback ? { platformContract: mockPlatformContractWithout('publishBatched', 'deliverReceivedBatch') } : {});
		await follow(busB, 'other');
		try {
			wrapped.publishBatched([
				{ topic: 'chat', event: 'msg', data: 0, coalesceKey: 'position' },
				{ topic: 'chat', event: 'msg', data: 1 },
				{ topic: 'chat', event: 'msg', data: 2, coalesceKey: 'position' },
				{ topic: 'chat', event: 'msg', data: 3, coalesceKey: 'local' },
				{ topic: 'chat', event: 'msg', data: 4, coalesceKey: 'local', options: { relay: false } },
				{ topic: 'other', event: 'msg', data: 5, coalesceKey: 'cross-topic' },
				{ topic: 'chat', event: 'msg', data: 6, coalesceKey: 'cross-topic' }
			]);
			await until(() => b.published.length >= 3);
			await sleep(20);
			expect(b.published.map(entry => entry.data)).toEqual([1, 2, 6]);
			expect(a.published.map(entry => entry.data)).toEqual([1, 2, 4, 6]);
		} finally { await close(); }
	});

	it('forwards malformed entries even after finding a coalescing key', async () => {
		const { a, wrapped, close } = await pair('batch-coalesce-malformed:');
		const rejection = new TypeError('platform rejected malformed batch');
		a.publishBatched = () => { throw rejection; };
		try {
			expect(() => wrapped.publishBatched([
				{ topic: 'chat', event: 'msg', data: 0, coalesceKey: 'position' },
				null,
				{ topic: 'chat', event: 'msg', data: 1, coalesceKey: 'position' }
			])).toThrow(rejection);
		} finally { await close(); }
	});

	it('carries the seq choice of a shared-codec publishWire', async () => {
		const { a, b, wrapped, busB, close } = await pair('bs3:', wirePlatform);
		busB.wrap(b).registerWireCodec(sharedCodec);
		try {
			wrapped.publishWire('chat', 'snap', { n: 1 }, sharedCodec, { seq: false });
			await until(() => b.publishedWire.length === 1);
		} finally {
			await close();
		}
		expect(a.publishedWire[0].options).toEqual({ seq: false });
		expect(b.publishedWire[0].options).toEqual({ relay: false, seq: false });
	});

	it.each([undefined, false, true])('keeps codec compression %j when a peer uses JSON fallback', async compress => {
		const { b, wrapped, close } = await pair('wire-compression-fallback:', wirePlatform);
		try {
			wrapped.publishWire('chat', 'snap', 1, sharedCodec, { compress });
			await until(() => b.published.length === 1);
			expect(b.published[0].options).toEqual({ relay: false, compress: compress === true });
		} finally { await close(); }
	});

	it.each([0, -3, 1.5, '7', 2 ** 60, true, null])('stamps the counter for a peer envelope whose s is %j', async (s) => {
		const client = mockRedisClient('bs4:');
		const bus = createBus(client);
		const b = mockPlatform();
		b.trace.enabled = traced;
		await bus.activate(b);
		await follow(bus, 'chat');
		try {
			await inject(client, { instanceId: 'peer', topic: 'chat', event: 'msg', data: 1, s });
			await inject(client, { instanceId: 'peer', batch: [{ topic: 'chat', event: 'solo', data: 2, s }] });
			await inject(client, { instanceId: 'peer', batch: [
				{ topic: 'chat', event: 'b1', data: 3, s },
				{ topic: 'chat', event: 'b2', data: 4, s }
			] });
			await until(() => b.published.length === 4);
		} finally {
			await bus.deactivate();
		}
		expect(b.published[0].options).toEqual({ relay: false });
		expect(b.published[1].options).toEqual({ relay: false, compress: false });
		expect(b.published[2].options).toEqual({ relay: false });
		expect(b.published[3].options).toEqual({ relay: false });
	});

	it('keeps a peer envelope\'s s: false', async () => {
		const client = mockRedisClient('bs5:');
		const bus = createBus(client);
		const b = mockPlatform();
		b.trace.enabled = traced;
		await bus.activate(b);
		await follow(bus, 'chat');
		try {
			await inject(client, { instanceId: 'peer', topic: 'chat', event: 'msg', data: 1, s: false });
			await until(() => b.published.length === 1);
		} finally {
			await bus.deactivate();
		}
		expect(b.published[0].options).toEqual({ relay: false, seq: false });
	});

	it('gives topic() the adapter\'s helpers: options forwarded, counters default to 1, results returned', async () => {
		const { a, b, wrapped, close } = await pair('bs6:');
		try {
			a.subscribers = () => 1;
			const chat = wrapped.topic('chat');
			expect(chat.increment()).toBe(true);
			expect(chat.decrement(2, { seq: false })).toBe(true);
			expect(chat.publish('custom', { x: 1 }, { seq: 3 })).toBe(true);
			await until(() => b.published.length === 3);
		} finally {
			await close();
		}
		expect(a.published.map((f) => [f.event, f.data, f.options])).toEqual([
			['increment', 1, undefined],
			['decrement', 2, { seq: false }],
			['custom', { x: 1 }, { seq: 3 }]
		]);
		expect(b.published.map((f) => f.options)).toEqual([{ relay: false }, { relay: false, seq: false }, { relay: false, seq: 3 }]);
	});
});

describe('mockPlatform', () => {
	it('forwards each batch entry\'s options, as the adapter\'s batch does', () => {
		const p = mockPlatform();
		p.batch([{ topic: 't', event: 'e', data: 1, options: { seq: false } }]);
		expect(p.published[0].options).toEqual({ seq: false });
	});

	it('gives topic() the adapter\'s helpers', () => {
		const p = mockPlatform();
		p.subscribers = () => 1;
		expect(p.topic('t').increment()).toBe(true);
		expect(p.topic('t').created({ id: 1 }, { seq: false })).toBe(true);
		expect(p.published.map((f) => [f.event, f.data, f.options])).toEqual([
			['increment', 1, undefined],
			['created', { id: 1 }, { seq: false }]
		]);
	});
});
