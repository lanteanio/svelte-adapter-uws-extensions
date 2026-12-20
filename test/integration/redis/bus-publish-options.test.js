import { randomUUID } from 'node:crypto';
import { shardedPubsub } from '../helpers/capabilities.js';
import { it, expect } from 'vitest';
import { definePlatformContract, PLATFORM_CONTRACT, TEST_PLATFORM_CONTRACT } from 'svelte-adapter-uws/platform-contract';
import { createBackendClient, isClusterBackend } from '../helpers/backend.js';
import { createPubSubBus } from '../../../src/redis/pubsub.js';
import { createShardedBus } from '../../../src/redis/sharded-pubsub.js';
import { mockPlatform, mockPlatformContractWithout } from '../../helpers/mock-platform.js';

const receivers = {
	default: undefined,
	deliverReceivedBatch: definePlatformContract({
		schemaVersion: 1,
		adapter: 'extensions-test-alternate',
		members: { ...TEST_PLATFORM_CONTRACT.members, deliverReceivedBatch: { kind: 'function', context: 'worker' } }
	}),
	publishBatched: mockPlatformContractWithout('deliverReceivedBatch'),
	deliverReceived: mockPlatformContractWithout('deliverReceivedBatch', 'publishBatched')
};

const wait = ms => new Promise(resolve => setTimeout(resolve, ms));
async function until(check) {
	const deadline = Date.now() + 3000;
	while (!check()) {
		if (Date.now() > deadline) throw new Error('relay delivery timed out');
		await wait(5);
	}
}

const cases = ['pubsub', 'sharded'].filter(kind => kind !== 'sharded' || shardedPubsub)
	.flatMap(kind => [false, true].flatMap(traced => Object.keys(receivers).map(method => [kind, traced, method])));
it.each(cases)('%s relays compression and coalesced values (traced=%s, receiver=%s)', async (kind, traced, receiver) => {
	const client = createBackendClient({ keyPrefix: 'inttest-bus-options:' + randomUUID() + ':' });
	const topics = ['chat', 'other'];
	const create = (extra = {}) => (kind === 'pubsub'
		? createPubSubBus(client, { channel: client.key('bus:'), ...extra })
		: createShardedBus(client, { channelPrefix: client.key('sharded:'), ...extra }));
	const a = create(), b = receiver === 'default' ? create() : create({ platformContract: receivers[receiver] });
	const method = receiver === 'default'
		? (PLATFORM_CONTRACT.members.deliverReceivedBatch ? 'deliverReceivedBatch' : 'publishBatched')
		: receiver;
	const local = mockPlatform(), remote = mockPlatform();
	if (traced) local.traceContext = { traceparent: '00-0123456789abcdef0123456789abcdef-0123456789abcdef-01' };
	local.trace.enabled = traced;
	remote.trace.enabled = traced;
	if (receiver === 'publishBatched' || receiver === 'deliverReceived') delete remote.deliverReceivedBatch;
	if (method === 'deliverReceived') delete remote.publishBatched;
	const calls = [];
	const receive = remote[method];
	remote[method] = function (...args) {
		calls.push(args[0]);
		return receive.apply(this, args);
	};
	try {
		// Activation readies the subscriber. This test also needs a ready command connection.
		await client.redis.ping();
		await a.activate(local);
		await b.activate(remote);
		if (kind === 'sharded') for (const topic of topics) await b.follow(topic);
		const wrapped = a.wrap(local);
		wrapped.publish('chat', 'msg', 101, { compress: false, seq: 10, epoch: 0 });
		wrapped.batch([
			{ topic: 'chat', event: 'msg', data: 102, options: { compress: true, seq: 11, epoch: 4294967295 } },
			{ topic: 'chat', event: 'msg', data: 103, options: { compress: false } }
		]);
		wrapped.publishBatched([
			{ topic: 'chat', event: 'msg', data: 0, coalesceKey: 'position' },
			{ topic: 'chat', event: 'msg', data: 1 },
			{ topic: 'chat', event: 'msg', data: 2, coalesceKey: 'position', options: { seq: 12, epoch: 31 } },
			{ topic: 'chat', event: 'msg', data: 3, coalesceKey: 'local' },
			{ topic: 'chat', event: 'msg', data: 4, coalesceKey: 'local', options: { relay: false } },
			{ topic: 'other', event: 'msg', data: 5, coalesceKey: 'cross-topic' },
			{ topic: 'chat', event: 'msg', data: 6, coalesceKey: 'cross-topic' }
		]);
		wrapped.publishBatched([
			{ topic: 'chat', event: 'msg', data: 7 },
			{ topic: 'chat', event: 'msg', data: 8 }
		], { compress: true });
		// In sharded mode the two topics may arrive through different masters.
		// Observe a final publication on each before checking the coalesced result.
		for (const topic of topics) wrapped.publish(topic, 'options-complete', null);
		await until(() => topics.every(topic => remote.published.some(frame =>
			frame.topic === topic && frame.event === 'options-complete')));
		const data = remote.published.filter(frame => frame.event === 'msg');
		expect(remote.traceOperations.some(op => op.options.kind === 'consumer')).toBe(traced);
		expect(remote.published).toHaveLength(8 + topics.length);
		expect(data.map(frame => [frame.topic, frame.data])).toEqual([101, 102, 103, 1, 2, 6, 7, 8].map(value => ['chat', value]));
		expect(data.map(frame => frame.options.seq)).toEqual([10, 11, undefined, undefined, 12, undefined, undefined, undefined]);
		expect(data.map(frame => frame.options.epoch)).toEqual([0, 4294967295, undefined, undefined, 31, undefined, undefined, undefined]);
		expect(data.slice(0, 3).map(frame => frame.options.compress)).toEqual([false, true, false]);
		expect(data.slice(6).map(frame => frame.options.compress)).toEqual([true, true]);
		if (method === 'deliverReceived') {
			expect(calls).toHaveLength(remote.published.length);
			expect(remote.publishedBatches).toHaveLength(0);
			expect(data.slice(3, 6).map(frame => frame.options.compress)).toEqual([false, false, false]);
		} else {
			expect(calls.map(group => group.map(frame => frame.data))).toEqual([[1, 2, 6], [7, 8]]);
			expect(remote.publishedBatches.map(group => group.options)).toEqual([undefined, { compress: true }]);
			expect(data.slice(3, 6).map(frame => frame.options.compress)).toEqual([undefined, undefined, undefined]);
		}
	} finally {
		await a.deactivate();
		await b.deactivate();
		await client.quit();
	}
});

it.skipIf(!isClusterBackend()).each([
	['lazy', { lazyConnect: true }, false],
	['eager', { lazyConnect: false }, false],
	['lazy, fail-fast root', { lazyConnect: true, enableOfflineQueue: false }, true],
	['lazy, fail-fast node options', { lazyConnect: true, redisOptions: { enableOfflineQueue: false } }, true]
])('delivers fresh classic publications after %s Cluster startup', async (_label, options, failFast) => {
	const client = createBackendClient({ options });
	const channel = 'inttest-bus-startup:' + randomUUID();
	const errors = [], local = mockPlatform(), remote = mockPlatform();
	const breaker = { guard() {}, success() {}, failure(err) { errors.push(err); } };
	const a = createPubSubBus(client, { channel, breaker }), b = createPubSubBus(client, { channel });
	try {
		await a.activate(local);
		await b.activate(remote);
		if (options.lazyConnect) expect(client.redis.status).toBe('wait');
		const wrapped = a.wrap(local);
		wrapped.publish('room', 'msg', 0);
		if (failFast) {
			await until(() => errors.length > 0);
			expect(errors[0]).toMatchObject({ code: 'REDIS_CLUSTER_PUBLISHER_UNAVAILABLE' });
			await until(() => client.redis.status === 'ready' && client.redis.nodes('master').some(node => node.status === 'ready'));
		}
		for (let i = 1; i <= 300; i++) wrapped.publish('room', 'msg', i);
		await until(() => remote.published.some(frame => frame.event === 'msg' && frame.data === 300));
		const messages = frames => frames.filter(frame => frame.event === 'msg').map(frame => frame.data);
		const expected = Array.from({ length: 301 }, (_, i) => i);
		expect(messages(local.published)).toEqual(expected);
		expect(messages(remote.published)).toEqual(failFast ? expected.slice(1) : expected);
		if (!failFast) expect(errors).toEqual([]);
	} finally {
		await a.deactivate();
		await b.deactivate();
		await client.quit();
	}
});
