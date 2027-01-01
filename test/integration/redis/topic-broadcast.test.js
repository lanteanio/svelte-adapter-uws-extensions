import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import { createBackendClient, isClusterBackend, resetBackendKeys } from '../helpers/backend.js';
import { captureRegistered } from '../../helpers/diagnostic-line.js';
import { EXTENSIONS_ERROR_IDS } from '../../../src/error-registry.js';
import { createTopicBroadcast } from '../../../src/redis/topic-broadcast.js';
import { createCircuitBreaker } from '../../../src/shared/breaker.js';
import { setRuntimeEnv, resetRuntimeEnv } from '../../../src/shared/runtime.js';

function commandGate() {
	const pending = Promise.withResolvers();
	const resume = Promise.withResolvers();
	const sent = Promise.withResolvers();
	let blocked = false;
	let holdReply = false;
	return {
		block(on = true) { blocked = on; },
		blockNext() { blocked = 'once'; },
		blockReply() { holdReply = true; },
		pending: pending.promise,
		resume: resume.resolve,
		sent: sent.promise,
		intercept(connection, name) {
			const run = connection[name].bind(connection);
			connection[name] = async (...args) => {
				if (holdReply) {
					holdReply = false;
					const reply = await run(...args);
					pending.resolve();
					await resume.promise;
					return reply;
				}
				if (!blocked) return run(...args);
				if (blocked === 'once') blocked = false;
				pending.resolve();
				await resume.promise;
				const reply = run(...args);
				sent.resolve({ reply });
				return reply;
			};
		}
	};
}

// A Cluster carries the channel on a node duplicate that changes on reconnect.
function delaySubscription(client) {
	const gate = commandGate();
	let socket;
	function intercept(connection) {
		socket = connection;
		gate.intercept(connection, 'subscribe');
		return connection;
	}
	const duplicate = client.duplicate;
	client.duplicate = (...args) => {
		const sub = duplicate(...args);
		if (!sub.nodes) return intercept(sub);
		const nodes = sub.nodes.bind(sub);
		const wrapped = new WeakSet();
		sub.nodes = (...params) => {
			const list = nodes(...params);
			for (const node of list) {
				if (wrapped.has(node)) continue;
				wrapped.add(node);
				const open = node.duplicate.bind(node);
				node.duplicate = (...opts) => intercept(open(...opts));
			}
			return list;
		};
		return sub;
	};
	gate.connection = () => socket;
	gate.disconnect = () => {
		const closed = once(socket, client.redis.nodes ? 'end' : 'close');
		socket.stream.destroy();
		return closed;
	};
	return gate;
}

function delayPresence(redis, operation = 'ZADD') {
	const gate = commandGate();
	const define = redis.defineCommand.bind(redis);
	redis.defineCommand = (name, options) => {
		define(name, options);
		if (options.lua.includes(operation)) gate.intercept(redis, name);
	};
	return gate;
}

it.each(['startup', 'reconnect'])('waits for subscription and registration on %s before the first request', async stage => {
	const options = { keyPrefix: 'int-topic-ready:' };
	const first = createBackendClient(options);
	const second = createBackendClient(options);
	const subscription = delaySubscription(second);
	const registration = delayPresence(second.redis);
	const key = first.key('{topic-broadcast}:instances');
	const origin = createTopicBroadcast(first, { heartbeat: 60000 });
	const peer = createTopicBroadcast(second, { heartbeat: 60000 });
	try {
		await resetBackendKeys(first);
		// The transport can start before the application installs its handler.
		await origin.ready();
		expect(origin.onRequest(async () => ['origin'])).toBeUndefined();
		let served = 0;
		const serve = async () => {
			served++;
			// A peer missing from discovery would lose this reply after 50 ms.
			await new Promise(resolve => setTimeout(resolve, 120));
			return ['peer'];
		};
		if (stage === 'reconnect') {
			peer.onRequest(serve);
			await peer.ready();
			expect(await first.redis.zrem(key, peer.instanceId)).toBe(1);
		}
		subscription.block();
		registration.block();
		if (stage === 'reconnect') await subscription.disconnect();
		else expect(peer.onRequest(serve)).toBeUndefined();
		let settled = false;
		const ready = peer.ready();
		const finish = () => { settled = true; };
		ready.then(finish, finish);
		await subscription.pending;
		expect(await first.redis.zrange(key, 0, -1)).toEqual([origin.instanceId]);
		expect(settled).toBe(false);
		subscription.resume();
		await registration.pending;
		expect(await first.redis.zrange(key, 0, -1)).toEqual([origin.instanceId]);
		expect(settled).toBe(false);
		registration.resume();
		await ready;
		expect(await origin.broadcast('room', 'ping')).toEqual(['origin', 'peer']);
		expect(served).toBe(1);
		expect(await first.redis.zrange(key, 0, -1)).toContain(peer.instanceId);
	} finally {
		subscription.resume();
		registration.resume();
		await Promise.all([origin.destroy(), peer.destroy()]);
		await Promise.all([first.quit(), second.quit()]);
	}
});

describe('first broadcast after readiness', () => {
	let first, second, origin, peer, subscription, registration, key, channel;

	beforeEach(async () => {
		const options = { keyPrefix: 'int-topic-first:' };
		first = createBackendClient(options);
		const named = { connectionName: 'topic-first-peer' };
		second = createBackendClient({ ...options, options: isClusterBackend() ? { redisOptions: named } : named });
		subscription = delaySubscription(second);
		registration = delayPresence(second.redis);
		key = first.key('{topic-broadcast}:instances');
		channel = first.key('topic-broadcast:events');
		origin = createTopicBroadcast(first, { heartbeat: 200 });
		peer = createTopicBroadcast(second, { heartbeat: 200 });
		await resetBackendKeys(first);
		origin.onRequest(async () => ['origin']);
		await origin.ready();
	});

	afterEach(async () => {
		registration.resume();
		subscription.resume();
		await Promise.all([origin.destroy(), peer.destroy()]);
		await Promise.all([first.quit(), second.quit()]);
	});

	function start(wait = true) {
		peer.onRequest(async () => {
			await new Promise(resolve => setTimeout(resolve, 120));
			return ['peer'];
		});
		if (wait) return peer.ready();
	}

	async function checkDelivery() {
		expect(await first.redis.zrange(key, 0, -1)).toContain(peer.instanceId);
		expect(await origin.broadcast('room', 'ping', null, { timeoutMs: 1200 })).toEqual(['origin', 'peer']);
	}

	it('keeps restored presence when disconnect cleanup reaches Redis after the new write', async () => {
		const cleanup = delayPresence(second.redis, "'ZREM'");
		cleanup.intercept(second.redis, 'zrem');
		await start();
		cleanup.block();
		try {
			await subscription.disconnect();
			await cleanup.pending;
			await peer.ready();
			cleanup.resume();
			const { reply } = await cleanup.sent;
			await reply;
			await checkDelivery();
		} finally { cleanup.resume(); }
	});

	it('withdraws an expired registration while another worker still keeps the list alive', async () => {
		await origin.destroy();
		origin = createTopicBroadcast(first, { heartbeat: 10000 });
		await origin.ready();
		const cleanup = delayPresence(second.redis, "'ZREM'");
		await peer.destroy();
		peer = createTopicBroadcast(second, { presenceTtlMs: 180 });
		await start();
		cleanup.block();
		const closing = peer.destroy();
		try {
			await cleanup.pending;
			await new Promise(resolve => setTimeout(resolve, 250));
			expect(await first.redis.zscore(key, peer.instanceId)).not.toBeNull();
		} finally {
			cleanup.resume();
			await closing;
		}
		expect(await first.redis.zscore(key, peer.instanceId)).toBeNull();
		expect(await first.redis.zscore(key, origin.instanceId)).not.toBeNull();
	});

	it('withdraws an older registration if the write after a reconnect never landed', async () => {
		const cleanup = delayPresence(second.redis, "'ZREM'");
		await start();
		cleanup.blockNext();
		registration.block();
		let replacement;
		try {
			await subscription.disconnect();
			await cleanup.pending;
			await registration.pending;
			await peer.destroy();
			expect(await first.redis.zrange(key, 0, -1)).toEqual([origin.instanceId]);
			registration.block(false);
			replacement = createTopicBroadcast(second, { heartbeat: 200 });
			await replacement.ready();
			// The delayed removal names the stopped worker only.
			cleanup.resume();
			await (await cleanup.sent).reply;
			expect(new Set(await first.redis.zrange(key, 0, -1))).toEqual(new Set([origin.instanceId, replacement.instanceId]));
		} finally {
			cleanup.resume();
			await replacement?.destroy();
		}
	});

	it('ignores a write from a previous subscription even if it reaches Redis last', async () => {
		registration.blockNext();
		const ready = start();
		await registration.pending;
		await subscription.disconnect();
		await ready;
		registration.resume();
		const { reply } = await registration.sent;
		expect(await reply).toBe(0);
		await checkDelivery();
	});

	it('rejects when the command client ends during confirmation', async () => {
		await start();
		subscription.blockReply();
		const ready = peer.ready();
		await subscription.pending;
		const ended = once(second.redis, 'end');
		second.redis.disconnect();
		await ended;
		subscription.resume();
		await expect(ready).rejects.toMatchObject({ code: 'CONNECTION_FAILED' });
	});

	it('rejects when a breaker callback closes the command connection', async () => {
		await peer.destroy();
		const breaker = createCircuitBreaker({
			failureThreshold: 1, resetTimeout: 25,
			onStateChange: (_, state) => { if (state === 'healthy') second.redis.disconnect(); }
		});
		try {
			peer = createTopicBroadcast(second, { breaker });
			await start();
			breaker.failure(new Error('offline'));
			await expect.poll(() => breaker.state).toBe('probing');
			await expect(peer.ready()).rejects.toMatchObject({ code: 'CONNECTION_FAILED' });
		} finally { breaker.destroy(); }
	});

	it('rejects a confirmation processed past the deadline before the timer runs', async () => {
		await peer.destroy();
		peer = createTopicBroadcast(second, { requestTimeoutMs: 200 });
		await start();
		subscription.blockReply();
		const ready = peer.ready();
		await subscription.pending;
		subscription.resume();
		const until = performance.now() + 230;
		while (performance.now() < until) {}
		await expect(ready).rejects.toMatchObject({ code: 'OPERATION_TIMEOUT', ms: 200 });
		await peer.ready();
		await checkDelivery();
	});

	it('stops advertising and restores the channel after a stalled confirmation', async () => {
		await peer.destroy();
		peer = createTopicBroadcast(second, { requestTimeoutMs: 300, heartbeat: 100 });
		await start();
		const sub = subscription.connection();
		const socket = sub.stream;
		socket.pause();
		try {
			const ready = peer.ready();
			await expect.poll(() => sub.commandQueue.length).toBe(1);
			subscription.block();
			await expect(ready).rejects.toMatchObject({ code: 'OPERATION_TIMEOUT' });
			await expect.poll(() => socket.destroyed).toBe(true);
			await subscription.pending;
			await new Promise(resolve => setTimeout(resolve, 350));
			expect(await first.redis.zscore(key, peer.instanceId)).toBeNull();
			subscription.resume();
			await peer.ready();
			await checkDelivery();
		} finally { socket.resume(); }
	});

	if (isClusterBackend()) {
		it('rejects when a command socket ends while the Cluster client stays ready', async () => {
			await start();
			subscription.blockReply();
			const ready = peer.ready();
			await subscription.pending;
			const node = second.redis.nodes('master').find(node => node.status === 'ready');
			const ended = once(node, 'end');
			node.stream.destroy();
			await ended;
			subscription.resume();
			await expect(ready).rejects.toMatchObject({ code: 'CONNECTION_FAILED' });
			await peer.ready();
			await checkDelivery();
		});
	} else {
		it('detects a command reconnect even when the replacement is ready before confirmation', async () => {
			await start();
			subscription.blockReply();
			const ready = peer.ready();
			await subscription.pending;
			const reconnected = once(second.redis, 'ready');
			second.redis.stream.destroy();
			await reconnected;
			subscription.resume();
			await expect(ready).rejects.toMatchObject({ code: 'CONNECTION_FAILED' });
			await peer.ready();
			await checkDelivery();
		});

		it.each(['subscriber', 'command'])('clears the previous %s socket timer on transient close', async side => {
			await start();
			const conn = side === 'subscriber' ? subscription.connection() : second.redis;
			conn.options.socketTimeout = 400;
			conn.stream.pause();
			const pending = side === 'subscriber' ? peer.ready() : conn.ping().catch(() => {});
			await expect.poll(() => conn.commandQueue.length).toBe(1);
			const timer = conn.socketTimeoutTimer;
			expect(timer).toBeDefined();
			const reconnected = once(conn, 'ready');
			conn.stream.destroy();
			await reconnected;
			await pending;
			await peer.ready();
			expect(conn.socketTimeoutTimer).not.toBe(timer);
			const replacement = conn.stream;
			await new Promise(resolve => setTimeout(resolve, 450));
			expect(conn.stream).toBe(replacement);
			await checkDelivery();
		});
	}

	it('renews presence when the write reply arrives after the TTL', async () => {
		registration.blockReply();
		const ready = start();
		await registration.pending;
		expect(await first.redis.zrange(key, 0, -1)).toContain(peer.instanceId);
		await new Promise(resolve => setTimeout(resolve, 670));
		registration.resume();
		await ready;
		await checkDelivery();
	});

	it.each(['onRequest', 'ready'])('subscribes the new socket if the initial reply crosses a reconnect with %s', async method => {
		subscription.blockReply();
		const ready = start(method === 'ready');
		await subscription.pending;
		const old = subscription.connection();
		const reconnected = isClusterBackend() ? null : once(old, 'ready');
		await subscription.disconnect();
		if (reconnected) await reconnected;
		else await expect.poll(subscription.connection).not.toBe(old);
		subscription.resume();
		if (ready) await ready;
		else await expect.poll(() => first.redis.zscore(key, peer.instanceId)).not.toBeNull();
		await checkDelivery();
		await peer.ready();
		await checkDelivery();
	});

	it.each(['presence', 'confirmation'])('ignores a late %s reply before socket close reaches ioredis', async stage => {
		registration.blockReply();
		const ready = start();
		await registration.pending;
		if (stage === 'confirmation') {
			subscription.blockReply();
			registration.resume();
			await subscription.pending;
		}
		const socket = subscription.connection().stream;
		const emit = socket.emit;
		const closed = Promise.withResolvers();
		socket.emit = function (event, ...args) {
			if (event !== 'close') return emit.call(this, event, ...args);
			closed.resolve(() => emit.call(this, event, ...args));
			return true;
		};
		const servers = isClusterBackend() ? first.redis.nodes('all') : [first.redis];
		let killed = 0;
		for (const server of servers) {
			const rows = (await server.client('LIST', 'TYPE', 'pubsub')).split('\n');
			const row = rows.find(line => line.includes(' name=topic-first-peer ') && line.includes(' sub=1 '));
			if (row) killed += await server.client('KILL', 'ID', row.match(/^id=(\d+)/)[1]);
		}
		expect(killed).toBe(1);
		const notify = await closed.promise;
		try {
			const counts = await Promise.all(servers.map(server => server.pubsub('NUMSUB', channel)));
			expect(counts.reduce((sum, reply) => sum + reply[1], 0)).toBe(1);
			registration.resume();
			subscription.resume();
			const pending = new Promise(resolve => setTimeout(() => resolve('pending'), 60));
			expect(await Promise.race([ready, pending])).toBe('pending');
			await expect.poll(() => first.redis.zscore(key, peer.instanceId)).toBeNull();
		} finally { notify(); }
		await ready;
		await checkDelivery();
	});
});

it.each(['restore', 'deadline', 'refusal'])('checks the shared breaker before flushing a queued request on %s', async stage => {
	const options = { keyPrefix: 'int-topic-queued:' };
	const first = createBackendClient(options), second = createBackendClient(options);
	const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 25, probeConcurrency: 2 });
	const subscription = delaySubscription(first);
	const origin = createTopicBroadcast(first, { breaker, heartbeat: 60000 });
	const peer = createTopicBroadcast(second, { breaker, heartbeat: 60000 });
	let calls = 0;
	try {
		await resetBackendKeys(first);
		origin.onRequest(async () => ['origin']);
		peer.onRequest(async () => { calls++; return ['peer']; });
		await Promise.all([origin.ready(), peer.ready()]);
		subscription.block();
		await subscription.disconnect();
		await subscription.pending;
		breaker.failure(new Error('offline'));
		await expect.poll(() => breaker.state).toBe('probing');
		const replies = origin.broadcast('room', 'ping', null, { timeoutMs: 500 });
		if (stage === 'refusal') {
			breaker.failure(new Error('still offline'));
			subscription.resume();
			await replies;
			expect(calls).toBe(0);
			return;
		}
		await peer.ready();
		expect(breaker.state).toBe('healthy');
		if (stage === 'restore') subscription.resume();
		expect(await replies).toEqual(stage === 'restore' ? ['origin', 'peer'] : ['origin']);
		subscription.resume();
		await origin.ready();
		await expect.poll(() => calls).toBe(1);
	} finally {
		subscription.resume();
		await Promise.all([origin.destroy(), peer.destroy()]);
		breaker.destroy();
		await Promise.all([first.quit(), second.quit()]);
	}
});

it('accepts both successful presence probes when the first closes their shared breaker', async () => {
	const options = { keyPrefix: 'int-topic-probe:' };
	const first = createBackendClient(options), second = createBackendClient(options);
	const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 25, probeConcurrency: 2 });
	const origin = createTopicBroadcast(first, { breaker, heartbeat: 60000 });
	const peer = createTopicBroadcast(second, { breaker, heartbeat: 60000 });
	const a = delayPresence(first.redis), b = delayPresence(second.redis);
	try {
		await resetBackendKeys(first);
		origin.onRequest(async () => ['origin']);
		peer.onRequest(async () => ['peer']);
		await Promise.all([origin.ready(), peer.ready()]);
		a.block();
		b.block();
		breaker.failure(new Error('offline'));
		await expect.poll(() => breaker.state).toBe('probing');
		const left = origin.ready(), right = peer.ready();
		await Promise.all([a.pending, b.pending]);
		a.resume();
		await left;
		expect(breaker.state).toBe('healthy');
		b.resume();
		await right;
		expect(await origin.broadcast('room', 'ping')).toEqual(['origin', 'peer']);
	} finally {
		a.resume();
		b.resume();
		await Promise.all([origin.destroy(), peer.destroy()]);
		breaker.destroy();
		await Promise.all([first.quit(), second.quit()]);
	}
});

if (!isClusterBackend()) describe('standalone subscriber shutdown', () => {
	it('removes a paused presence write that lands after a terminal disconnect', async () => {
		const client = createBackendClient({ keyPrefix: 'int-topic-paused:', options: { retryStrategy: null } });
		const key = client.key('{topic-broadcast}:instances');
		const subscription = delaySubscription(client);
		const registration = delayPresence(client.redis);
		const peer = createTopicBroadcast(client, { heartbeat: 60000 });
		try {
			await resetBackendKeys(client);
			registration.block();
			const ready = peer.ready();
			await registration.pending;
			await client.redis.client('PAUSE', 1000, 'WRITE');
			registration.resume();
			await registration.sent;
			await subscription.disconnect();
			await expect(ready).rejects.toMatchObject({ code: 'CONNECTION_FAILED' });
			await client.redis.client('UNPAUSE');
			// A write on the same connection fences the paused registration.
			await client.redis.zrem(key, 'unused');
			await expect.poll(() => client.redis.zscore(key, peer.instanceId)).toBeNull();
		} finally {
			registration.resume();
			await peer.destroy();
			await client.quit();
		}
	});

	it('reports terminal startup failure once to synchronous callers and allows retry', async () => {
		const client = createBackendClient({ keyPrefix: 'int-topic-end:' });
		const duplicate = client.duplicate;
		let sub;
		client.duplicate = opts => {
			sub = duplicate({ ...opts, retryStrategy: null });
			sub.once('connect', () => sub.stream.destroy());
			return sub;
		};
		const errors = [];
		const sink = captureRegistered();
		const peer = createTopicBroadcast(client, { onError: error => errors.push(error) });
		try {
			expect(peer.onRequest(async () => [])).toBeUndefined();
			await new Promise(resolve => sub.once('end', resolve));
			await new Promise(resolve => setImmediate(resolve));
			client.duplicate = duplicate;
			await peer.ready();
			expect(sub.socketTimeoutTimer).toBeUndefined();
			expect(errors).toHaveLength(1);
			expect(sink.ids().filter(id => id === EXTENSIONS_ERROR_IDS.TOPIC_BROADCAST_SUBSCRIBE)).toHaveLength(1);
		} finally {
			sink.stop();
			await peer.destroy();
			await client.quit();
		}
	});

	it('releases the socket timeout of each stalled subscriber after retry and shutdown', async () => {
		const client = createBackendClient({ keyPrefix: 'int-topic-timers:', options: { socketTimeout: 5000 } });
		const duplicate = client.duplicate;
		const connections = [];
		client.duplicate = opts => {
			const sub = duplicate(opts);
			connections.push(sub);
			if (connections.length <= 6) sub.once('ready', () => sub.stream.pause());
			return sub;
		};
		const peer = createTopicBroadcast(client, { requestTimeoutMs: 150 });
		const sink = captureRegistered();
		try {
			for (let i = 0; i < 6; i++) {
				await expect(peer.ready()).rejects.toMatchObject({ code: 'OPERATION_TIMEOUT' });
			}
			await peer.ready();
		} finally {
			sink.stop();
			await peer.destroy();
			await client.quit();
		}
		expect(connections).toHaveLength(7);
		await expect.poll(() => connections.every(sub => sub.status === 'end')).toBe(true);
		expect(connections.filter(sub => sub.socketTimeoutTimer?.hasRef())).toHaveLength(0);
	});
});

it('sends an in-flight reply while the subscriber is still reconnecting', async () => {
	const options = { keyPrefix: 'int-topic-reply:' };
	const first = createBackendClient(options);
	const second = createBackendClient(options);
	const subscription = delaySubscription(second);
	const lookup = delayPresence(first.redis, "'ZRANGEBYSCORE', KEYS[1], now");
	const origin = createTopicBroadcast(first);
	const peer = createTopicBroadcast(second);
	const received = Promise.withResolvers();
	const reply = Promise.withResolvers();
	try {
		await resetBackendKeys(first);
		peer.onRequest(() => { received.resolve(); return reply.promise; });
		await peer.ready();
		lookup.blockReply();
		const result = origin.broadcast('room', 'ping');
		// A peer without a subscriber leaves the list. The origin reads it first.
		await Promise.all([received.promise, lookup.pending]);
		lookup.resume();
		subscription.block();
		await subscription.disconnect();
		await subscription.pending;
		reply.resolve(['peer']);
		expect(await result).toEqual(['peer']);
	} finally {
		subscription.resume();
		reply.resolve([]);
		await Promise.all([origin.destroy(), peer.destroy()]);
		await Promise.all([first.quit(), second.quit()]);
	}
});

it.each(['subscribe', 'presence'])('destroy rejects readiness during %s without waiting for Redis to resume', async stage => {
	const client = createBackendClient({ keyPrefix: 'int-topic-destroy:' });
	const gate = stage === 'subscribe' ? delaySubscription(client) : delayPresence(client.redis);
	const key = client.key('{topic-broadcast}:instances');
	const peer = createTopicBroadcast(client);
	try {
		await resetBackendKeys(client);
		gate.block();
		const ready = peer.ready();
		await gate.pending;
		const closing = peer.destroy();
		await expect(ready).rejects.toMatchObject({ code: 'TOPIC_BROADCAST_DESTROYED' });
		await closing;
		gate.resume();
		await gate.sent;
		await expect(peer.ready()).rejects.toMatchObject({ code: 'TOPIC_BROADCAST_DESTROYED' });
		await expect.poll(() => client.redis.zrange(key, 0, -1)).toEqual([]);
	} finally {
		gate.resume();
		await peer.destroy();
		await client.quit();
	}
});

it('needs no Redis command or key beyond the list, its channel and scripts', async () => {
	const username = 'topic-' + randomUUID(), password = randomUUID();
	const keyPrefix = username + ':';
	const admin = createBackendClient({ keyPrefix });
	await admin.redis.ping();
	const nodes = isClusterBackend() ? admin.redis.nodes('all') : [admin.redis];
	const credentials = { username, password };
	const connect = () => createBackendClient({ keyPrefix, options: isClusterBackend() ? { redisOptions: credentials } : credentials });
	const clients = [], topics = [];
	const breaker = createCircuitBreaker({ failureThreshold: 1 });
	try {
		await Promise.all(nodes.map(node => node.acl('SETUSER', username, 'on', '>' + password, '-@all', '+info', '+cluster',
			'+eval', '+evalsha', '+time', '+zadd', '+zrem', '+zrangebyscore', '+zremrangebyscore', '+pttl', '+pexpire', '+publish', '+subscribe',
			'~' + keyPrefix + '{topic-broadcast}:instances', 'resetchannels', '&' + keyPrefix + 'topic-broadcast:events')));
		for (const name of ['origin', 'peer']) {
			clients.push(connect());
			const topic = createTopicBroadcast(clients.at(-1), { heartbeat: 100, breaker });
			topics.push(topic);
			topic.onRequest(async () => {
				// A peer missing from the list would lose this reply after 50 ms.
				if (name === 'peer') await new Promise(resolve => setTimeout(resolve, 120));
				return [name];
			});
			await topic.ready();
		}
		const [origin, peer] = topics;
		await new Promise(resolve => setTimeout(resolve, 250));
		expect(await origin.broadcast('room', 'ping', null, { timeoutMs: 1200 })).toEqual(['origin', 'peer']);
		await peer.destroy();
		expect(await admin.redis.zrange(admin.key('{topic-broadcast}:instances'), 0, -1)).toEqual([origin.instanceId]);
		expect(breaker.state).toBe('healthy');
	} finally {
		await Promise.all(topics.map(topic => topic.destroy()));
		breaker.destroy();
		await Promise.all(clients.map(client => client.quit().catch(() => {})));
		await Promise.all(nodes.map(node => node.acl('DELUSER', username)));
		await admin.quit();
	}
});

it('rejects a refused presence write and retries without another onRequest', async () => {
	const client = createBackendClient({ keyPrefix: 'int-topic-refused:' });
	const key = client.key('{topic-broadcast}:instances');
	const breaker = createCircuitBreaker({ failureThreshold: 1 });
	const peer = createTopicBroadcast(client, { breaker });
	try {
		await client.redis.set(key, 'wrong type');
		peer.onRequest(async () => []);
		await expect(peer.ready()).rejects.toThrow(/WRONGTYPE/);
		expect(breaker.state).toBe('broken');
		await client.redis.del(key);
		await expect(peer.ready()).rejects.toMatchObject({ code: 'CIRCUIT_BROKEN' });
		expect(await client.redis.exists(key)).toBe(0);
		breaker.reset();
		await peer.ready();
		expect(await client.redis.zrange(key, 0, -1)).toEqual([peer.instanceId]);
	} finally {
		await peer.destroy();
		breaker.destroy();
		await client.quit();
	}
});

it('keeps both broadcasters live when their wall clocks differ by more than the presence TTL', async () => {
	const options = { keyPrefix: 'int-topic-broadcast:' };
	const first = createBackendClient(options), second = createBackendClient(options);
	const key = first.key('{topic-broadcast}:instances');
	const peer = createTopicBroadcast(first, { heartbeat: 20000, presenceTtlMs: 30000 });
	const origin = createTopicBroadcast(second, { heartbeat: 20000, presenceTtlMs: 30000 });
	try {
		await resetBackendKeys(first);
		// Stamp each replica under its own clock before either heartbeat repeats.
		setRuntimeEnv({ clock: { wallEpoch: () => Date.now() - 600000 } });
		peer.onRequest(async () => {
			// A known peer gets the full budget, beyond the 50 ms discovery window.
			await new Promise(resolve => setTimeout(resolve, 100));
			return ['peer'];
		});
		await expect.poll(() => first.redis.zrange(key, 0, -1)).toContain(peer.instanceId);
		setRuntimeEnv({ clock: { wallEpoch: () => Date.now() + 600000 } });
		origin.onRequest(async () => ['local']);
		await expect.poll(() => second.redis.zrange(key, 0, -1)).toContain(origin.instanceId);
		expect(await second.redis.zrange(key, 0, -1)).toContain(peer.instanceId);
		expect(await origin.broadcast('room', 'ping')).toEqual(['local', 'peer']);
	} finally {
		resetRuntimeEnv();
		await Promise.all([origin.destroy(), peer.destroy()]);
		await Promise.all([first.quit(), second.quit()]);
	}
});

describe('a peer that needs 150 ms to answer', () => {
	let first, second, origin, peer, breaker;

	beforeEach(async () => {
		const options = { keyPrefix: 'int-topic-broadcast:' };
		first = createBackendClient(options);
		second = createBackendClient(options);
		await resetBackendKeys(first);
		breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 50 });
		origin = createTopicBroadcast(first, { breaker, heartbeat: 60000 });
		peer = createTopicBroadcast(second, { heartbeat: 60000 });
		origin.onRequest(async () => ['local']);
		peer.onRequest(async () => {
			await new Promise(resolve => setTimeout(resolve, 150));
			return ['peer'];
		});
		const key = first.key('{topic-broadcast}:instances');
		await expect.poll(async () => (await first.redis.zrange(key, 0, -1)).length).toBe(2);
	});

	afterEach(async () => {
		breaker.destroy();
		await Promise.all([origin.destroy(), peer.destroy()]);
		await Promise.all([first.quit(), second.quit()]);
	});

	async function timed(timeoutMs) {
		const started = performance.now();
		const replies = await origin.broadcast('room', 'ping', null, { timeoutMs });
		return [replies, performance.now() - started];
	}

	it('is included when the request is the first one after an outage', async () => {
		breaker.failure(new Error('another store failed'));
		await expect.poll(() => breaker.state, { interval: 5 }).toBe('probing');
		const [replies, took] = await timed(2000);
		expect(replies).toEqual(['local', 'peer']);
		expect(took).toBeLessThan(1500);
		expect(breaker.state).toBe('healthy');
	});

	it('costs one full wait, not one per call, while the peer list cannot be read', async () => {
		const key = first.key('{topic-broadcast}:instances');
		await first.redis.del(key);
		await first.redis.set(key, 'not a sorted set');
		const [replies, waited] = await timed(1000);
		expect(replies).toEqual(['local', 'peer']);
		expect(waited).toBeGreaterThanOrEqual(990);
		for (let i = 0; i < 3; i++) {
			breaker.reset();
			const [again, took] = await timed(1000);
			expect(again).toEqual(['local', 'peer']);
			expect(took).toBeLessThan(600);
		}
	});

	it('collects a peer reply already buffered in the socket when the event loop stalls past the deadline', async () => {
		peer.onRequest(async () => ['peer']);
		// Warm up every Cluster master connection before the event-loop stall so
		// keyless publish never hits a lazy TLS handshake during the busy wait.
		if (typeof second.redis.nodes === 'function') {
			await Promise.all(second.redis.nodes('master').map(node => node.ping()));
		}
		const publish = second.redis.publish.bind(second.redis);
		let stalled = false;
		second.redis.publish = (channel, payload) => {
			const sent = publish(channel, payload);
			if (!stalled && JSON.parse(payload).k === 'trep') {
				stalled = true;
				setImmediate(() => {
					const until = performance.now() + 220;
					while (performance.now() < until) {}
				});
			}
			return sent;
		};
		try {
			const [replies] = await timed(150);
			expect(stalled).toBe(true);
			expect(replies).toEqual(['local', 'peer']);
		} finally {
			second.redis.publish = publish;
		}
	});
});

it('sends the request once at the deadline when the first reply subscription stalls', async () => {
	const options = { keyPrefix: 'int-topic-broadcast-slow-sub:' };
	const first = createBackendClient(options);
	const second = createBackendClient(options);
	await resetBackendKeys(first);
	const subscription = delaySubscription(first);
	subscription.block();
	const origin = createTopicBroadcast(first, { heartbeat: 60000 });
	const peer = createTopicBroadcast(second, { heartbeat: 60000 });
	let served = 0;
	origin.onRequest(async () => ['local']);
	peer.onRequest(async () => { served++; return ['peer']; });
	try {
		const key = first.key('{topic-broadcast}:instances');
		await expect.poll(async () => (await first.redis.zrange(key, 0, -1)).length).toBe(1);
		const started = performance.now();
		const replies = await origin.broadcast('room', 'ping', null, { timeoutMs: 100 });
		expect(performance.now() - started).toBeLessThan(250);
		expect(replies).toEqual(['local']);
		await expect.poll(() => served).toBe(1);
		subscription.resume();
		await new Promise(resolve => setTimeout(resolve, 150));
		expect(served).toBe(1);
	} finally {
		subscription.resume();
		await Promise.all([origin.destroy(), peer.destroy()]);
		await Promise.all([first.quit(), second.quit()]);
	}
});
