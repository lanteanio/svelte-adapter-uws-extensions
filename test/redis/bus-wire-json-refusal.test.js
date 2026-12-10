// A stateless wire publish reaches the other instances as JSON. An adapter can
// deliver it to local readers that all decode the codec without serializing
// the value to JSON at all, so a value with no JSON form (a BigInt, a cycle, a
// throwing toJSON) would be stamped and delivered here and then fail to relay.
// Each bus builds its relay payload before the local call, so the wrapped
// publishWire refuses such a value with nothing stamped and nothing delivered.

import { describe, it, expect, vi } from 'vitest';
import { TEST_PLATFORM_CONTRACT } from 'svelte-adapter-uws/platform-contract';
import { mockRedisClient } from '../../src/testing/mock-redis.js';
import { mockPlatform } from '../helpers/mock-platform.js';
import { createPubSubBus } from '../../src/redis/pubsub.js';
import { createShardedBus } from '../../src/redis/sharded-pubsub.js';

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function until(check, timeoutMs = 2000) {
	const start = Date.now();
	while (!check()) {
		if (Date.now() - start > timeoutMs) throw new Error('condition never held');
		await sleep(5);
	}
}

const sharedCodec = {
	capability: 'test.binary-readers:1',
	schemaVersion: 1,
	shared: true,
	encode: (event, data) => new TextEncoder().encode(event + ':' + typeof data)
};

// Every local reader decodes the codec, and nothing relays in-process, so the
// platform encodes binary and never asks for the value's JSON form. It takes a
// seq and delivers before it reports the commit, as the adapter does.
function binaryReaderPlatform(traced) {
	const p = mockPlatform();
	p.trace.enabled = traced;
	p.seqsTaken = 0;
	p.delivered = [];
	p.publishWire = (topic, event, data, wire, options) => {
		const seq = ++p.seqsTaken;
		p.delivered.push({ topic, event, seq, frame: wire.encode(event, data) });
		options?.onCommit?.({ seq, relayed: false });
		return true;
	};
	p.registerWireCodec = () => {};
	return p;
}

const BUSES = [
	['pubsub bus', (client) => createPubSubBus(client, { platformContract: TEST_PLATFORM_CONTRACT }), 'publish'],
	['sharded bus', (client) => createShardedBus(client, { platformContract: TEST_PLATFORM_CONTRACT }), 'spublish']
];

const PATHS = [
	['untraced', false, false],
	['traced', true, false],
	['untraced with a commit receipt', false, true],
	['traced with a commit receipt', true, true]
];

describe.each(BUSES)('the %s', (_name, createBus, publishCommand) => {
	it.each(PATHS)('refuses a wire value with no JSON form before the local call (%s)', async (_path, traced, receipt) => {
		const client = mockRedisClient('wire-json-refusal:');
		const bus = createBus(client);
		const platform = binaryReaderPlatform(traced);
		const relayed = vi.spyOn(client.redis, publishCommand);
		await bus.activate(platform);
		const wrapped = bus.wrap(platform);
		const commits = [];
		const chatRelays = () => relayed.mock.calls.filter((call) => String(call[1]).includes('"topic":"chat"'));
		const options = () => (receipt ? { onCommit: (r) => commits.push(r.seq) } : undefined);
		try {
			const cycle = { name: 'cycle' };
			cycle.self = cycle;
			const values = [{ count: 1n }, cycle, { toJSON() { throw new TypeError('no JSON form'); } }];
			for (const value of values) {
				expect(() => wrapped.publishWire('chat', 'update', value, sharedCodec, options())).toThrow(TypeError);
			}
			expect(platform.seqsTaken).toBe(0);
			expect(platform.delivered).toEqual([]);
			expect(commits).toEqual([]);
			await sleep(20);
			expect(chatRelays()).toEqual([]);

			// A value that has a JSON form still goes out locally and to Redis.
			wrapped.publishWire('chat', 'update', { count: 1 }, sharedCodec, options());
			expect(platform.seqsTaken).toBe(1);
			expect(platform.delivered).toHaveLength(1);
			expect(commits).toEqual(receipt ? [1] : []);
			await until(() => chatRelays().length === 1);
			expect(chatRelays()[0][1]).toContain('"count":1');
		} finally {
			await bus.deactivate();
		}
	});
});
