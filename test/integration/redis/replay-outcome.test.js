import { exerciseReplayWrapper } from '../helpers/replay-wrapper.js';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { WebSocket } from 'ws';
import { createTestServer } from 'svelte-adapter-uws/testing';
import { nativeTestServer } from '../helpers/capabilities.js';
import { createBackendClient, isClusterBackend } from '../helpers/backend.js';
import { createReplay, features } from '../../../src/redis/replay.js';
import { createCircuitBreaker } from '../../../src/shared/breaker.js';

const clients = [], stores = [];
afterEach(async () => {
	for (const store of stores.splice(0)) store.destroy();
	await Promise.all(clients.splice(0).map(client => client.quit()));
});

describe.each(['sortedset', 'stream'])('Redis %s replay outcomes', storage => {
	function setup(options = {}, instrument) {
		const client = createBackendClient({ keyPrefix: 'inttest-replay-outcome:' + randomUUID() + ':' });
		clients.push(client);
		instrument?.(client.redis);
		const store = createReplay(client, { storage, ...options });
		stores.push(store);
		return store;
	}

	it('forwards sequence authority through an opted-in wrapper', async () => {
		await exerciseReplayWrapper(setup());
	});

	it('reports a committed zero-recipient publish, a live transport failure, and typed caller refusals', async () => {
		const store = setup(), platform = { publish: vi.fn().mockReturnValue(false) };
		expect(store.features).toBe(features);
		await expect(store.publish(platform, 'a', 'e', null, { seq: 4 })).resolves.toEqual({
			outcome: 'committed', phase: 'complete', persisted: true, broadcasted: false, seq: 4
		});
		const failure = new Error('fanout');
		platform.publish.mockImplementation(() => { throw failure; });
		await expect(store.publish(platform, 'a', 'e', null, { seq: 7 })).resolves.toEqual({
			outcome: 'fanout-failed', phase: 'fanout', persisted: true, broadcasted: null, seq: 7, error: failure
		});
		await expect(store.publish(platform, 'a', 'e', null, { seq: 7 })).rejects.toMatchObject({ code: 'REPLAY_SEQ_NOT_INCREASING' });
		expect((await store.read('a', 0)).events.map(e => e.seq)).toEqual([4, 7]);
	});

	it('only offers a fallback for a confirmed pre-write refusal and distinguishes failed fallback delivery', async () => {
		const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 60000 });
		breaker.failure();
		const a = setup({ breaker }), b = setup({ breaker, localFanoutOnStorageFailure: true });
		const platform = { publish: vi.fn(() => true) };
		await expect(a.publish(platform, 'a', 'e', 1)).resolves.toMatchObject({ outcome: 'storage-rejected', persisted: false, broadcasted: false });
		expect(platform.publish).not.toHaveBeenCalled();
		await expect(b.publish(platform, 'b', 'e', 1)).resolves.toMatchObject({ outcome: 'degraded', persisted: false, broadcasted: true });
		expect(platform.publish).toHaveBeenCalledExactlyOnceWith('b', 'e', 1, { seq: false });
		platform.publish.mockImplementation(() => { throw new Error('partial delivery'); });
		await expect(b.publish(platform, 'b', 'e', 1)).resolves.toMatchObject({ outcome: 'indeterminate', phase: 'fanout', persisted: false, broadcasted: null });
	});

	it.each(['OOM', 'READONLY', 'NOPERM'])('delivers locally on a Redis %s refusal before append', async refusal => {
		const store = setup({ localFanoutOnStorageFailure: true }, redis => {
			const define = redis.defineCommand.bind(redis);
			redis.defineCommand = (name, options) => {
				// Return a real server error before the append without changing
				// memory, failover or ACL settings for other users of the server.
				const lua = options.lua.includes('local function maintain()')
					? `do return redis.error_reply('${refusal} rejected') end\n` + options.lua
					: options.lua;
				return define(name, { ...options, lua });
			};
		});
		const platform = { publish: vi.fn(() => true) };
		await expect(store.publish(platform, 'a', 'e', 1)).resolves.toMatchObject({
			outcome: 'degraded', persisted: false, broadcasted: true, error: { message: refusal + ' rejected' }
		});
		expect(platform.publish).toHaveBeenCalledExactlyOnceWith('a', 'e', 1, { seq: false });
		// READONLY triggers createRedisClient's default reconnectOnError; ioredis
		// ends the socket before its status leaves 'ready', so wait for the
		// automatic reconnect to finish before verifying storage state.
		if (refusal === 'READONLY') {
			await vi.waitFor(async () => {
				expect((await store.read('a', 0)).events).toEqual([]);
			}, { timeout: 5000 });
		} else {
			expect((await store.read('a', 0)).events).toEqual([]);
		}
	});

	it('does not deliver or retry when the real append succeeds and the reply is lost', async () => {
		const lost = new Error('reply was disconnected'), platform = { publish: vi.fn() };
		const store = setup({ localFanoutOnStorageFailure: true }, redis => {
			const define = redis.defineCommand.bind(redis);
			redis.defineCommand = (name, options) => {
				define(name, options);
				if (!options.lua.includes('local function maintain()')) return;
				const send = redis[name].bind(redis);
				redis[name] = async (...args) => {
					const result = await send(...args);
					if (Array.isArray(result) && typeof result[0] === 'number') throw lost;
					return result;
				};
			};
		});
		await expect(store.publish(platform, 'a', 'e', 1)).resolves.toEqual({
			outcome: 'indeterminate', phase: 'storage', persisted: null, broadcasted: false, error: lost
		});
		expect(platform.publish).not.toHaveBeenCalled();
		expect((await store.read('a', 0)).events).toHaveLength(1);
	});

	it.runIf(nativeTestServer)('sends a stored event once with its epoch when Redis refuses maintenance', async () => {
		const admin = createBackendClient();
		clients.push(admin);
		await admin.redis.ping();
		const nodes = isClusterBackend() ? admin.redis.nodes('all') : [admin.redis];
		const username = 'replay-' + randomUUID(), password = randomUUID();
		const command = storage === 'stream' ? 'pexpireat' : 'zremrangebyrank';
		const opened = Promise.withResolvers();
		const server = await createTestServer({ handler: { open(ws) { opened.resolve(ws); } } });
		const socket = server.track(new WebSocket(server.wsUrl)), frames = [];
		socket.on('message', raw => {
			const frame = JSON.parse(raw.toString());
			if (frame.topic === 'room') frames.push(frame);
		});
		try {
			await once(socket, 'open');
			await server.platform.subscribe(await opened.promise, 'room');
			await Promise.all(nodes.map(node => node.acl('SETUSER', username, 'on', '>' + password, '~*', '&*', '+@all', '-' + command)));
			const auth = { username, password };
			const client = createBackendClient({ keyPrefix: username + ':', options: isClusterBackend() ? { redisOptions: auth } : auth });
			clients.push(client);
			const store = createReplay(client, { storage, size: 5, ttlSeconds: 30 });
			stores.push(store);
			const events = Array.from({ length: 8 }, (_, i) => ({ data: i + 1, seq: i + 1 }));
			for (const { data, seq } of events) {
				const result = await store.publish(server.platform, 'room', 'put', data);
				const outcome = storage === 'sortedset' && seq <= 5 ? 'committed' : 'retention-failed';
				expect(result).toMatchObject({ outcome, persisted: true, broadcasted: true, seq });
			}
			const epoch = Number(await admin.redis.get(client.key('replay:epoch:{room}')));
			expect(epoch).toBeGreaterThan(0);
			expect(await store.currentEpoch('room')).toBe(epoch);
			await expect.poll(() => frames).toMatchObject(events);
			// Older adapters only carry the sequence on a JSON frame.
			for (const frame of frames) if ('epoch' in frame) expect(frame.epoch).toBe(epoch);
		} finally {
			socket.terminate();
			await server.close();
			await Promise.all(nodes.map(node => node.acl('DELUSER', username)));
		}
	});

	it('reports a failed post-append Redis command without sending an unsequenced duplicate', async () => {
		const store = setup({ localFanoutOnStorageFailure: true }, redis => {
			const define = redis.defineCommand.bind(redis);
			redis.defineCommand = (name, options) => {
				// Inject a real WRONGTYPE at the first maintenance command, inside
				// the atomic script, after the stream or sorted-set entry exists.
				const lua = options.lua.replace('local function maintain()', "local function maintain()\nredis.call('LLEN', KEYS[2])");
				return define(name, { ...options, lua });
			};
		});
		const platform = { publish: vi.fn() };
		const outcome = await store.publish(platform, 'a', 'e', 1);
		expect(outcome).toMatchObject({ outcome: 'retention-failed', phase: 'retention', seq: 1, persisted: true, broadcasted: false });
		expect(outcome.error.message).toMatch(/WRONGTYPE/i);
		expect(platform.publish).toHaveBeenCalledExactlyOnceWith('a', 'e', 1, expect.objectContaining({ seq: 1, epoch: await store.currentEpoch('a') }));
		expect((await store.read('a', 0)).events).toHaveLength(1);
		const failure = new Error('fanout');
		platform.publish.mockImplementation(() => { throw failure; });
		const both = await store.publish(platform, 'a', 'e', 2);
		expect(both).toMatchObject({ outcome: 'retention-failed', seq: 2, persisted: true, broadcasted: null });
		expect(both.error).toBeInstanceOf(AggregateError);
		expect(both.error.errors).toContain(failure);
		expect(both.error.errors.some(error => /WRONGTYPE/i.test(error.message))).toBe(true);
		// The stored topic still counts toward maxTopics.
		const [client] = clients;
		expect(await client.redis.zscore(client.key('replay:topics:{replay-topics}'), 'a')).not.toBeNull();
	});
});
