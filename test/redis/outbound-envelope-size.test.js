import { describe, it, expect, vi } from 'vitest';
import { mockRedisClient } from '../../src/testing/mock-redis.js';
import { mockPlatform } from '../../src/testing/mock-platform.js';
import { createPubSubBus } from '../../src/redis/pubsub.js';
import { createShardedBus } from '../../src/redis/sharded-pubsub.js';
import { createTopicBroadcast } from '../../src/redis/topic-broadcast.js';
import { resetRuntimeEnv, setRuntimeEnv } from '../../src/shared/runtime.js';

const settle = () => new Promise((resolve) => setTimeout(resolve, 10));
const factories = [
	['pubsub', (client, options) => createPubSubBus(client, options)],
	['sharded', (client, options) => createShardedBus(client, { ...options, shardKey: () => 'all' })]
];

for (const traced of [false, true]) describe.each(factories)('%s outbound envelope limits, traced=' + traced, (_name, createBus) => {
	it.each(['publish', 'batch', 'publishWire', 'relayCoalesced'])('reports and skips oversized %s relays, then recovers', async (method) => {
		const client = mockRedisClient();
		const a = mockPlatform(), b = mockPlatform();
		a.trace.enabled = traced;
		a.traceContext = { traceparent: '00-0123456789abcdef0123456789abcdef-0123456789abcdef-01' };
		a.publishWire = vi.fn(() => true);
		const origin = createBus(client, { maxEnvelopeBytes: 320 });
		const peer = createBus(client, { maxEnvelopeBytes: 320 });
		const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
		await origin.activate(a);
		await peer.activate(b);
		if (peer.follow) await peer.follow('chat');
		const wrapped = origin.wrap(a);
		const publish = vi.spyOn(client.redis, 'publish');
		const spublish = vi.spyOn(client.redis, 'spublish');
		const send = (data) => {
			if (method === 'publishWire') return wrapped.publishWire('chat', 'msg', data, { shared: true, capability: 'test:1' });
			if (method === 'relayCoalesced') return wrapped.relayCoalesced('chat', 'msg', data, 'key');
			if (method === 'publish') return wrapped.publish('chat', 'msg', data);
			return wrapped[method]([{ topic: 'chat', event: 'msg', data }]);
		};
		try {
			send(String.fromCharCode(0x20ac).repeat(120));
			send(String.fromCharCode(0x20ac).repeat(120));
			await settle();
			expect(b.published).toHaveLength(0);
			expect(publish).not.toHaveBeenCalled();
			expect(spublish).not.toHaveBeenCalled();
			expect(warn).toHaveBeenCalledOnce();
			expect(warn.mock.calls[0][0]).toContain('event=redis.pubsub.envelope.oversized');
			expect(warn.mock.calls[0][0]).not.toContain(String.fromCharCode(0x20ac));
			if (method === 'publishWire') expect(a.publishWire).toHaveBeenCalledTimes(2);
			else if (method !== 'relayCoalesced') expect(a.published).toHaveLength(2);
			send('ok');
			await settle();
			if (method !== 'relayCoalesced') expect(b.published).toHaveLength(1);
			send(String.fromCharCode(0x20ac).repeat(120));
			expect(warn).toHaveBeenCalledTimes(2);
		} finally {
			await origin.deactivate();
			await peer.deactivate();
			warn.mockRestore();
		}
	});

	it('rejects an oversized complete wire batch envelope before local delivery', async () => {
		const client = mockRedisClient();
		const a = mockPlatform();
		a.trace.enabled = traced;
		const bus = createBus(client, { maxEnvelopeBytes: 320 });
		const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
		try {
			expect(() => bus.wrap(a).publishBatched(Array.from({ length: 4 }, () => ({ topic: 'chat', event: 'msg', data: 'x'.repeat(50) })))).toThrow(RangeError);
			expect(warn).not.toHaveBeenCalled();
			expect(a.published).toHaveLength(0);
		} finally {
			await bus.deactivate();
			warn.mockRestore();
		}
	});
});

it('rejects oversized topic requests before serving local subscribers', async () => {
	const client = mockRedisClient();
	const broadcast = createTopicBroadcast(client, { maxEnvelopeBytes: 320 });
	const handler = vi.fn(async () => []);
	broadcast.onRequest(handler);
	try {
		await expect(broadcast.broadcast('chat', 'msg', String.fromCharCode(0x20ac).repeat(120))).rejects.toThrow('maxEnvelopeBytes');
		expect(handler).not.toHaveBeenCalled();
	} finally {
		await broadcast.destroy();
	}
});

it('reports oversized topic replies without publishing them and re-arms after a valid reply', async ({ onTestFinished }) => {
	vi.useFakeTimers();
	setRuntimeEnv({ clock: { monotonic: () => performance.now() } });
	onTestFinished(() => { resetRuntimeEnv(); vi.useRealTimers(); });
	const client = mockRedisClient();
	const requestTimeoutMs = 15;
	const requester = createTopicBroadcast(client, { maxEnvelopeBytes: 320, requestTimeoutMs });
	const responder = createTopicBroadcast(client, { maxEnvelopeBytes: 320 });
	let data = String.fromCharCode(0x20ac).repeat(120);
	responder.onRequest(async () => [{ ok: true, reply: data }]);
	const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
	async function request() {
		const replies = requester.broadcast('chat', 'msg', null);
		// The fake clock charges 1 ms for the turn that empties the socket.
		await vi.advanceTimersByTimeAsync(requestTimeoutMs + 1);
		return replies;
	}
	try {
		expect(await request()).toEqual([]);
		expect(await request()).toEqual([]);
		expect(warn).toHaveBeenCalledOnce();
		expect(warn.mock.calls[0][0]).toContain('event=redis.topic-broadcast.envelope.oversized');
		data = 'ok';
		expect(await request()).toEqual([{ ok: true, reply: 'ok' }]);
		data = String.fromCharCode(0x20ac).repeat(120);
		expect(await request()).toEqual([]);
		expect(warn).toHaveBeenCalledTimes(2);
	} finally {
		await requester.destroy();
		await responder.destroy();
		warn.mockRestore();
	}
});
