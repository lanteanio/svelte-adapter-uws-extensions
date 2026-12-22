import { afterEach, describe, expect, it, vi } from 'vitest';
import { createTestServer } from 'svelte-adapter-uws/testing';
import { TEST_PLATFORM_CONTRACT } from 'svelte-adapter-uws/platform-contract';
import { createRelayCodecs } from '../../src/redis/_relay-codec.js';
import { createPubSubBus } from '../../src/redis/pubsub.js';
import { createShardedBus } from '../../src/redis/sharded-pubsub.js';
import { EXTENSIONS_ERROR_IDS } from '../../src/error-registry.js';
import { setRuntimeEnv, resetRuntimeEnv } from '../../src/shared/runtime.js';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { mockPlatform } from '../helpers/mock-platform.js';
import { captureRegistered } from '../helpers/diagnostic-line.js';

// A relayed shared publishWire is re-encoded on the receiving instance. These
// tests receive it on the adapter's real test server, with one ws client that
// advertises the codec's capability and one that does not, and a peer bus on
// the same Redis as the publisher.

let uWS;
try { uWS = (await import('svelte-adapter-uws/internal/native')).default; } catch { uWS = null; }
if (!uWS && process.env.REQUIRE_UWS === '1') throw new Error('uWebSockets.js is required');
const describeUWS = uWS ? describe : describe.skip;

const CAPABILITY = 'test.shared:1';
const TOPIC = 'world';

async function expectSnapshot(c, tick, seq, epoch) {
	expect(c.generations).toEqual([{ seq, epoch }]);
	const frame = { topic: TOPIC, event: 'snapshot', data: { tick }, seq };
	// Published adapters and local builds can share a version but serialize
	// epochs differently. Compare with a numbered JSON delivery that bypasses
	// both the bus and the codec on the same connection.
	const probe = { topic: TOPIC, event: 'probe', data: null, seq: seq + 1 };
	c.server.platform.deliverReceived(TOPIC, probe.event, probe.data, { seq: probe.seq, epoch });
	for (const client of [c.capable, c.plain]) {
		await expect.poll(() => client.events().length, { timeout: 3000 }).toBe(2);
		const carriesEpoch = Object.hasOwn(client.events()[1], 'epoch');
		expect(client.events()).toEqual(carriesEpoch ? [{ ...frame, epoch }, { ...probe, epoch }] : [frame, probe]);
		expect(client.binary).toEqual([]);
	}
}

const cleanups = [];
afterEach(async () => {
	try {
		for (const cleanup of cleanups.splice(0).reverse()) await cleanup();
	} finally {
		resetRuntimeEnv();
	}
});

function sharedCodec(encode) {
	return { capability: CAPABILITY, schemaVersion: 1, shared: true, encode };
}

const buses = {
	pubsub: {
		create: (redis) => createPubSubBus(redis, { platformContract: TEST_PLATFORM_CONTRACT }),
		follow: async () => {},
		id: EXTENSIONS_ERROR_IDS.PUBSUB_RELAY_CODEC_FAILED,
		event: 'redis.pubsub.relay.codec.failed'
	},
	sharded: {
		create: (redis) => createShardedBus(redis, { platformContract: TEST_PLATFORM_CONTRACT }),
		follow: (bus) => bus.follow(TOPIC),
		id: EXTENSIONS_ERROR_IDS.SHARDED_RELAY_CODEC_FAILED,
		event: 'redis.sharded-pubsub.relay.codec.failed'
	}
};

async function connect(url, caps) {
	const { WebSocket } = await import('ws');
	const ws = new WebSocket(url);
	const json = [];
	const binary = [];
	ws.on('message', (raw, isBinary) => {
		if (isBinary) { binary.push(new Uint8Array(raw)); return; }
		try { json.push(JSON.parse(raw.toString())); } catch { /* not JSON */ }
	});
	await new Promise((resolve, reject) => {
		ws.once('open', resolve);
		ws.once('error', reject);
	});
	cleanups.push(() => ws.terminate());
	// The server handles frames in order, so the subscribe ack also says the
	// capabilities are recorded.
	if (caps) ws.send(JSON.stringify({ type: 'hello', caps }));
	ws.send(JSON.stringify({ type: 'subscribe', topic: TOPIC, ref: 1 }));
	await expect.poll(() => json.find((m) => m.ref === 1), { timeout: 3000 }).toMatchObject({ type: 'subscribed' });
	return {
		json,
		binary,
		events: () => json.filter((m) => m.topic === TOPIC && typeof m.event === 'string')
	};
}

/**
 * One receiving instance (the test server with `codec` registered through its
 * bus) and one publishing peer on the same Redis.
 */
async function cluster(kind, codec, prefix) {
	const redis = mockRedisClient(kind + '-codec:');
	const server = await createTestServer({ handler: {} });
	const receiver = buses[kind].create(redis);
	const register = vi.spyOn(server.platform, 'registerWireCodec');
	const args = prefix === undefined ? [codec] : [prefix, codec];
	receiver.wrap(server.platform).registerWireCodec(...args);
	expect(register.mock.calls).toEqual([args]);
	register.mockRestore();
	const generations = [];
	const receiving = Object.create(server.platform, {
		deliverReceived: { value(topic, event, data, options) {
			generations.push({ seq: options.seq, epoch: options.epoch });
			return server.platform.deliverReceived(topic, event, data, options);
		} }
	});
	await receiver.activate(receiving);
	await buses[kind].follow(receiver);

	const peer = buses[kind].create(redis);
	const peerPlatform = mockPlatform();
	await peer.activate(peerPlatform);
	// The publisher's own codec encodes; only the receiver's is under test.
	const published = sharedCodec(() => new Uint8Array([1]));
	const send = (data, options) => peer.wrap(peerPlatform).publishWire(TOPIC, 'snapshot', data, published, options);

	const diagnostics = captureRegistered();
	cleanups.push(async () => {
		diagnostics.stop();
		await receiver.deactivate();
		await peer.deactivate();
		await server.close();
	});
	const capable = await connect(server.wsUrl, [CAPABILITY]);
	const plain = await connect(server.wsUrl, null);
	const reports = () => diagnostics.records.filter((r) => r.event === buses[kind].event);
	return { server, receiver, send, capable, plain, reports, diagnostics, generations };
}

for (const kind of Object.keys(buses)) {
	describeUWS(`${kind} bus: a relayed shared codec that fails to encode`, () => {
		it.each([['codec', undefined], ['prefix, codec', 'wor']])('a codec registered with (%s) sends the binary frame to the capable client and JSON to the other', async (_form, prefix) => {
			const c = await cluster(kind, sharedCodec(() => new Uint8Array([7, 7, 7])), prefix);
			c.send({ tick: 1 });
			await expect.poll(() => c.plain.events().length, { timeout: 3000 }).toBe(1);
			await expect.poll(() => c.capable.binary.length, { timeout: 3000 }).toBe(1);
			expect(c.capable.binary[0][0]).toBe(0x03);
			expect(Array.from(c.capable.binary[0].slice(-3))).toEqual([7, 7, 7]);
			expect(c.capable.events()).toEqual([]);
			expect(c.reports()).toEqual([]);
		});

		it('a codec class with private fields encodes relayed frames', async () => {
			class Codec {
				#version = 1;
				get capability() { return 'test.shared:' + this.#version; }
				get schemaVersion() { return this.#version; }
				get shared() { return this.#version === 1; }
				canEncode() { return this.#version === 1; }
				encode() { return new Uint8Array([7, this.#version]); }
			}
			const c = await cluster(kind, new Codec());
			c.send({ tick: 1 });
			await expect.poll(() => c.plain.events().length, { timeout: 3000 }).toBe(1);
			await expect.poll(() => c.capable.binary.length, { timeout: 3000 }).toBe(1);
			expect(Array.from(c.capable.binary[0].slice(-2))).toEqual([7, 1]);
		});

		it('a throwing codec still delivers the JSON envelope to every subscriber, with the carried seq', async () => {
			const c = await cluster(kind, sharedCodec((event, data) => {
				throw new Error('cannot encode tick ' + data.tick + ' for user-a');
			}));
			c.send({ tick: 41 }, { seq: 9, epoch: 17001 });
			await expect.poll(() => c.capable.events().length, { timeout: 3000 }).toBe(1);
			await expect.poll(() => c.plain.events().length, { timeout: 3000 }).toBe(1);
			await expectSnapshot(c, 41, 9, 17001);

			const reports = c.reports();
			expect(reports).toHaveLength(1);
			expect(c.diagnostics.ids()).toContain(buses[kind].id);
			expect(reports[0]).toMatchObject({ severity: 'error', dataClass: 'operational' });
			expect(reports[0].attributes).toEqual({ failure: 'encode-threw', capability: CAPABILITY, connections: 1, repeated: 0 });
			// Neither the codec's error text nor the topic is reported.
			const text = JSON.stringify(reports[0]);
			expect(text).not.toContain('user-a');
			expect(text).not.toContain('cannot encode');
			expect(text).not.toContain(TOPIC);
		});

		it.each([['text', () => 'not bytes'], ['an object with the Uint8Array prototype', () => Object.create(Uint8Array.prototype)]])('a codec returning %s delivers JSON', async (_label, payload) => {
			const c = await cluster(kind, sharedCodec(payload));
			c.send({ tick: 2 });
			await expect.poll(() => c.capable.events().length, { timeout: 3000 }).toBe(1);
			await expect.poll(() => c.plain.events().length, { timeout: 3000 }).toBe(1);
			expect(c.capable.events()[0]).toMatchObject({ event: 'snapshot', data: { tick: 2 } });
			expect(c.capable.binary).toEqual([]);
			expect(c.reports().map((r) => r.attributes)).toEqual([
				{ failure: 'invalid-payload', capability: CAPABILITY, connections: 1, repeated: 0 }
			]);
		});

		it('the next frame is encoded again once the codec can', async () => {
			let broken = true;
			const c = await cluster(kind, sharedCodec(() => {
				if (broken) throw new Error('not yet');
				return new Uint8Array([5]);
			}));
			c.send({ tick: 1 });
			await expect.poll(() => c.capable.events().length, { timeout: 3000 }).toBe(1);
			broken = false;
			c.send({ tick: 2 });
			await expect.poll(() => c.capable.binary.length, { timeout: 3000 }).toBe(1);
			await expect.poll(() => c.plain.events().length, { timeout: 3000 }).toBe(2);
			expect(c.capable.events()).toHaveLength(1);
			// A failure on a topic whose subscribers already receive binary
			// frames reaches them as JSON too.
			broken = true;
			c.send({ tick: 3 });
			await expect.poll(() => c.capable.events().length, { timeout: 3000 }).toBe(2);
			await expect.poll(() => c.plain.events().length, { timeout: 3000 }).toBe(3);
			expect(c.capable.binary).toHaveLength(1);
		});

		it('reports once per codec and failure kind per minute, then one counted summary', async () => {
			// The report interval's clock and timer; every other timer stays native.
			let monotonic = 1_000_000;
			const summaries = [];
			setRuntimeEnv({
				clock: { monotonic: () => monotonic },
				timers: {
					set: (cb, ms, ...args) => {
						if (ms !== 60_000) return setTimeout(cb, ms, ...args);
						const handle = { cb, cleared: false, unref() {} };
						summaries.push(handle);
						return handle;
					},
					clear: (handle) => {
						if (handle && typeof handle.cb === 'function') handle.cleared = true;
						else clearTimeout(handle);
					}
				}
			});
			let mode = 'throw';
			const c = await cluster(kind, sharedCodec(() => {
				if (mode === 'throw') throw new Error('no');
				return 12;
			}));
			const delivered = async (count) => expect.poll(() => c.plain.events().length, { timeout: 3000 }).toBe(count);

			for (let i = 0; i < 5; i++) c.send({ tick: i });
			await delivered(5);
			expect(c.capable.events()).toHaveLength(5);
			expect(c.reports().map((r) => r.attributes)).toEqual([
				{ failure: 'encode-threw', capability: CAPABILITY, connections: 1, repeated: 0 }
			]);

			// The other failure kind has its own interval.
			mode = 'invalid';
			monotonic += 1000;
			c.send({ tick: 5 });
			c.send({ tick: 6 });
			await delivered(7);
			expect(c.reports().map((r) => r.attributes.failure)).toEqual(['encode-threw', 'invalid-payload']);
			expect(summaries).toHaveLength(2);

			// The first interval ends: its four unreported frames in one event.
			monotonic += 59_000;
			summaries[0].cb();
			expect(c.reports()).toHaveLength(3);
			expect(c.reports()[2].attributes).toEqual({ failure: 'encode-threw', capability: CAPABILITY, connections: null, repeated: 4 });

			// A failure after the interval is reported at once and opens a new one.
			mode = 'throw';
			c.send({ tick: 7 });
			await delivered(8);
			expect(c.reports()).toHaveLength(4);
			expect(c.reports()[3].attributes).toEqual({ failure: 'encode-threw', capability: CAPABILITY, connections: 1, repeated: 0 });

			// An interval with nothing more to count ends silently.
			monotonic += 60_000;
			summaries[2].cb();
			expect(c.reports()).toHaveLength(4);

			// deactivate() cancels the pending summary of the invalid-payload interval.
			expect(summaries[1].cleared).toBe(false);
			await c.receiver.deactivate();
			expect(summaries[1].cleared).toBe(true);
		});

		it('delivers through the JSON path instead of throwing when a wire envelope names a registered stateful codec', async () => {
			let called = 0;
			const stateful = {
				capability: CAPABILITY,
				schemaVersion: 1,
				state: () => ({ seen: 0 }),
				encode() {
					called++;
					throw new Error('stateful codec must not run on shared wire relay');
				}
			};
			const c = await cluster(kind, stateful);
			c.send({ tick: 99 }, { seq: 4, epoch: 17002 });
			await expect.poll(() => c.capable.events().length, { timeout: 3000 }).toBe(1);
			await expect.poll(() => c.plain.events().length, { timeout: 3000 }).toBe(1);
			await expectSnapshot(c, 99, 4, 17002);
			expect(called).toBe(0);
			expect(c.reports()).toEqual([]);
		});
	});
}

it('omits stateful codecs from the relay codec registry and clears any earlier stateless entry', () => {
	const relay = createRelayCodecs(() => {});
	relay.register({ capability: 'cap:1', encode: () => new Uint8Array([1]) });
	expect(relay.codecs.has('cap:1')).toBe(true);
	relay.register({ capability: 'cap:1', state: () => ({}), encode: () => { throw new Error('stateful'); } });
	expect(relay.codecs.has('cap:1')).toBe(false);
});

it('bounds report timers under codec churn and resumes counting newly observed failures when space opens', () => {
	let time = 0;
	const handles = new Set();
	const reports = [];
	setRuntimeEnv({ clock: { monotonic: () => time }, timers: {
		set(callback) { const handle = { callback, unref() {} }; handles.add(handle); return handle; },
		clear(handle) { handles.delete(handle); }
	} });
	const relay = createRelayCodecs(attributes => reports.push(attributes));
	const send = capability => {
		if (!relay.codecs.has(capability)) relay.register({ capability, encode() { throw new Error('test'); } });
		expect(relay.codecs.get(capability).encode('event', {})).toBeNull();
	};
	for (let i = 0; i < 1100; i++) send('codec-' + i);
	for (let i = 0; i < 1100; i++) send('codec-' + i);
	expect(handles.size).toBe(1024);
	expect(reports).toHaveLength(1024);
	// A paused event loop can receive a new report when the deadlines have
	// passed but their callbacks have not yet run.
	time = 60001;
	send('newly-observed');
	expect(handles.size).toBeLessThanOrEqual(1024);
	expect(reports.at(-1)).toMatchObject({ capability: 'newly-observed', repeated: 0 });
	expect(reports).toContainEqual({ failure: 'encode-threw', capability: 'codec-0', connections: null, repeated: 1 });
	relay.reset();
	expect(handles.size).toBe(0);
});
