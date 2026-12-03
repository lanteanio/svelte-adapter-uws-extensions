// Bench: cost of one envelope on the bus receive path, from the subscriber's
// message listener to the platform call. Measures a relayed shared wire
// publish whose codec encodes successfully, with a plain publish as the
// control.
//
// Run each tree in its own process, alternating, and compare:
//   node --expose-gc bench/micro-bus-wire-receive.mjs
//   BENCH_SRC=/abs/path/to/other/src node --expose-gc bench/micro-bus-wire-receive.mjs
// Pin the process to one core on a machine that is doing other work.
//
// BENCH_BUS=sharded measures createShardedBus. BENCH_REAL=1 delivers through
// the adapter's test server to one binary-capable ws client instead of the
// stand-in platform, which adds the adapter's own fan-out to every sample.
//
// Reference run (Node 24.13.1, stand-in platform, 300 x 20,000 envelopes):
//   pubsub:  wire median 565.9 ns vs plain 458.7 ns (delta +109.8 ns)
//   sharded: wire median 722.7 ns vs plain 579.7 ns (delta +112.6 ns)

import { performance } from 'node:perf_hooks';
import { isUint8Array } from 'node:util/types';
import { pathToFileURL } from 'node:url';
import { resolve } from 'node:path';

const srcRoot = process.env.BENCH_SRC
	? pathToFileURL(resolve(process.env.BENCH_SRC) + '/').href
	: new URL('../src/', import.meta.url).href;
const sharded = process.env.BENCH_BUS === 'sharded';
const real = process.env.BENCH_REAL === '1';

const { mockRedisClient } = await import(srcRoot + 'testing/mock-redis.js');
const { mockPlatform } = await import(srcRoot + 'testing/mock-platform.js');
const { createPubSubBus } = await import(srcRoot + 'redis/pubsub.js');
const { createShardedBus } = await import(srcRoot + 'redis/sharded-pubsub.js');

const TOPIC = 'world:1';
const payload = new Uint8Array(48);
const codec = {
	capability: 'bench.shared:1',
	schemaVersion: 1,
	shared: true,
	encode(event, data) {
		encodes++;
		payload[0] = data.tick & 255;
		return payload;
	}
};

let encodes = 0;
let sink = 0;

// What the adapter's stateless publishWire does with the codec before it
// sends anything: the same property reads, one encode, one payload check.
function standInPlatform() {
	const p = mockPlatform();
	p.publish = () => { sink++; return true; };
	p.publishWire = (topic, event, data, wire) => {
		if (wire.state) throw new Error('stateless only');
		const encoded = wire.encode(event, data);
		if (encoded != null && !isUint8Array(encoded)) throw new TypeError('wire.encode must return Uint8Array or null');
		sink += wire.schemaVersion + wire.capability.length + (wire.shared ? 1 : 0) + encoded.length;
		return true;
	};
	p.registerWireCodec = () => {};
	return p;
}

async function realPlatform() {
	const { createTestServer } = await import('svelte-adapter-uws/testing');
	const { WebSocket } = await import('ws');
	const sockets = [];
	const server = await createTestServer({ handler: { open(ws) { sockets.push(ws); } } });
	const client = new WebSocket(server.wsUrl);
	client.on('message', () => { sink++; });
	await new Promise((ok, fail) => { client.once('open', ok); client.once('error', fail); });
	client.send(JSON.stringify({ type: 'hello', caps: [codec.capability] }));
	while (sockets.length === 0) await new Promise((r) => setTimeout(r, 5));
	await server.platform.subscribe(sockets[0], TOPIC);
	await new Promise((r) => setTimeout(r, 50));
	return { platform: server.platform, close: async () => { client.terminate(); await server.close(); } };
}

const client = mockRedisClient();
const duplicates = [];
const duplicate = client.redis.duplicate.bind(client.redis);
client.redis.duplicate = (...args) => {
	const dup = duplicate(...args);
	duplicates.push(dup);
	return dup;
};

const target = real ? await realPlatform() : { platform: standInPlatform(), close: async () => {} };
const bus = sharded ? createShardedBus(client) : createPubSubBus(client);
bus.wrap(target.platform).registerWireCodec(codec);
await bus.activate(target.platform);
if (sharded) await bus.follow(TOPIC);

const channel = sharded ? 'uws:sharded:' + TOPIC : 'uws:pubsub';
const listenerName = sharded ? 'smessage' : 'message';
const listener = duplicates.map((dup) => dup._listeners.get(listenerName)).find(Boolean);
if (!listener) throw new Error('no subscriber listener found');

const wireEnvelope = JSON.stringify({ instanceId: 'peer', wire: true, capability: codec.capability, topic: TOPIC, event: 'snapshot', data: { tick: 7, x: 1.5, y: 2.5 } });
const plainEnvelope = JSON.stringify({ instanceId: 'peer', topic: TOPIC, event: 'snapshot', data: { tick: 7, x: 1.5, y: 2.5 } });

// Many short rounds: on a busy machine the fastest rounds are the ones nothing
// preempted, so the low percentiles are the stable figures.
const ROUNDS = Number(process.env.BENCH_ROUNDS || 300);
const ITERS = Number(process.env.BENCH_ITERS || (real ? 4000 : 20000));
// A real socket only drains between tasks, so the real mode yields often.
const SLICE = real ? 500 : ITERS;

async function round(envelope) {
	let elapsed = 0;
	for (let done = 0; done < ITERS; done += SLICE) {
		const start = performance.now();
		for (let i = 0; i < SLICE; i++) listener(channel, envelope);
		elapsed += performance.now() - start;
		if (real) await new Promise((r) => setImmediate(r));
	}
	return (elapsed * 1e6) / ITERS;
}

// Both envelope shapes go through the receive path before anything is timed,
// as on a live bus, and the two envelopes alternate so drift in the
// machine's load reaches both.
for (let i = 0; i < 3; i++) {
	await round(wireEnvelope);
	await round(plainEnvelope);
}
const wire = [];
const plain = [];
for (let i = 0; i < ROUNDS; i++) {
	if (i % 10 === 0 && typeof globalThis.gc === 'function') globalThis.gc();
	wire.push(await round(wireEnvelope));
	plain.push(await round(plainEnvelope));
}
// The plain publish is the control: it runs the same receive path without
// the codec, in the same moments as the wire publish, so the per-round
// difference is what the wire publish costs on top of it.
const quantile = (values, q) => values.slice().sort((a, b) => a - b)[Math.floor((values.length - 1) * q)];
const line = (name, values) => `${name}  min ${quantile(values, 0).toFixed(1)} ns  p10 ${quantile(values, 0.1).toFixed(1)}  median ${quantile(values, 0.5).toFixed(1)}`;
const label = (sharded ? 'sharded' : 'pubsub') + (real ? ' real' : '');
console.log(line(`${label} wire receive `, wire));
console.log(line(`${label} plain receive`, plain));
console.log(`${label} wire minus plain, per round  median ${quantile(wire.map((w, i) => w - plain[i]), 0.5).toFixed(1)} ns`);
console.log(`encodes ${encodes}  sink ${sink}`);

await bus.deactivate();
await target.close();
