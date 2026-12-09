import { randomUUID } from 'node:crypto';
import Redis from 'ioredis';
import { createRedisClient } from '../../../src/redis/index.js';
import { ConnectionError } from '../../../src/shared/errors.js';
import { it, expect } from 'vitest';
import { createBackendClient } from '../helpers/backend.js';
import { guardSubscriber, openSubscriber } from '../../../src/shared/redis-subscriber.js';

it.each([false, true])('orders handshake unsubscribe after offline subscribe (all=%s)', async (all) => {
	const admin = createBackendClient();
	await admin.redis.ping();
	const source = typeof admin.redis.nodes === 'function' ? admin.redis.nodes('master')[0] : admin.redis;
	const subscriber = guardSubscriber(source.duplicate({ lazyConnect: true, enableOfflineQueue: true, enableReadyCheck: true }), 'test');
	const topic = 'inttest-handshake:' + (all ? 'all' : 'single');
	let undo;
	let duringHandshake = false;
	subscriber.once('connect', () => {
		duringHandshake = subscriber.status === 'connect';
		undo = all ? subscriber.unsubscribe() : subscriber.unsubscribe(topic);
	});
	try {
		await subscriber.subscribe(topic);
		await undo;
		expect(duringHandshake).toBe(true);
		expect(Number((await source.pubsub('NUMSUB', topic))[1])).toBe(0);
	} finally {
		subscriber.disconnect();
		await admin.quit();
	}
});

it('rejects held calls and callbacks during a fatal AUTH failure', async () => {
	const admin = createBackendClient();
	await admin.redis.ping();
	const source = typeof admin.redis.nodes === 'function' ? admin.redis.nodes('master')[0] : admin.redis;
	const subscriber = guardSubscriber(source.duplicate({ lazyConnect: true, enableOfflineQueue: true, enableReadyCheck: true, username: 'missing-handshake-test-user', password: 'wrong', retryStrategy: () => 10 }), 'test');
	let count = 0;
	let callbackError;
	const attempt = new Promise((resolve) => subscriber.once('connect', () => {
		subscriber.subscribe('inttest-handshake:auth', (error) => { count++; callbackError = error; }).then(resolve, resolve);
	}));
	try {
		void subscriber.connect().catch(() => {});
		expect(await attempt).toBeInstanceOf(Error);
		expect(callbackError).toBeInstanceOf(Error);
		expect(count).toBe(1);
	} finally {
		subscriber.disconnect();
		await admin.quit();
	}
});


it.each([false, true])('keeps an unsubscribe across a closed handshake behind an offline subscribe (all=%s)', async all => {
	const admin = createBackendClient();
	await admin.redis.ping();
	const source = typeof admin.redis.nodes === 'function' ? admin.redis.nodes('master')[0] : admin.redis;
	const subscriber = guardSubscriber(source.duplicate({ lazyConnect: true, enableOfflineQueue: true, enableReadyCheck: true, maxRetriesPerRequest: 1, retryStrategy: () => 10 }), 'test');
	const topic = 'inttest-handshake:closed:' + all;
	let undo, rejected;
	subscriber.once('connect', () => {
		undo = (all ? subscriber.unsubscribe() : subscriber.unsubscribe(topic)).catch(error => { rejected = error; });
		subscriber.stream.destroy();
	});
	try {
		await subscriber.subscribe(topic);
		await undo;
		expect(rejected).toBeUndefined();
		expect(Number((await source.pubsub('NUMSUB', topic))[1])).toBe(0);
		expect(await source.publish(topic, 'after release')).toBe(0);
	} finally { subscriber.disconnect(); await admin.quit(); }
});

// The driver's documented protocol option arrived with RESP3 support.
const protocols = Redis.defaultOptions?.protocol === 3 ? [undefined, 3] : [undefined];
it.each(protocols)('runs startup work under the configured ACL identity on both package connections (protocol %s)', async protocol => {
	const admin = createBackendClient();
	const username = 'inttest-startup-' + randomUUID(), password = randomUUID();
	let client, owner;
	try {
		await admin.redis.ping();
		owner = typeof admin.redis.nodes === 'function' ? admin.redis.nodes('master')[0] : admin.redis;
		// Redis 6 handles QUIT outside its ACL command table. Later versions
		// expose it there and require the grant for graceful client teardown.
		const [quitCommand] = await owner.call('COMMAND', 'INFO', 'QUIT');
		const teardown = quitCommand ? ['+quit'] : [];
		await owner.acl('SETUSER', username, 'reset', 'on', '>' + password, '+ping', '+acl|whoami', ...teardown);
		client = createRedisClient({
			url: 'redis://' + owner.options.host + ':' + owner.options.port, autoShutdown: false,
			options: { ...(protocol && { protocol }), username, password, lazyConnect: true, enableReadyCheck: false, disableClientInfo: true }
		});
		const connections = [client.redis, client.duplicate()];
		await Promise.all(connections.map(async connection => {
			const ready = connection.connect();
			const identity = connection.acl('WHOAMI');
			const liveness = connection.ping();
			await ready;
			expect(await identity).toBe(username);
			expect(await liveness).toBe('PONG');
		}));
	} finally {
		try { await client?.quit(); }
		finally {
			try { if (owner) await owner.acl('DELUSER', username); }
			finally { await admin.quit(); }
		}
	}
});

it('executes nothing as default on refused AUTH across primary and duplicate connections', async () => {
	const admin = createBackendClient();
	const id = randomUUID();
	const username = 'inttest-refused-auth-' + id;
	const keyA = `inttest-refused-auth:{${id}}:a`;
	const keyB = `inttest-refused-auth:{${id}}:b`;
	const chan = 'inttest-refused-auth:chan:' + id;
	let clientA, clientB, clientC, observer, openSub, owner;
	try {
		await admin.redis.ping();
		if (typeof admin.redis.nodes === 'function') {
			const slot = await admin.redis.cluster('KEYSLOT', keyA);
			const owners = admin.redis.slots?.[slot];
			const targetKey = Array.isArray(owners) ? owners[0] : null;
			owner = admin.redis.nodes('master').find((n) => `${n.options.host}:${n.options.port}` === targetKey) ?? admin.redis.nodes('master')[0];
		} else {
			owner = admin.redis;
		}
		await owner.acl('SETUSER', username, 'reset', 'on', '>valid-' + id, '+ping');
		const url = 'redis://' + owner.options.host + ':' + owner.options.port;

		// Observe the target channel directly so any leaked PUBLISH is caught live.
		const received = [];
		observer = owner.duplicate({ lazyConnect: true });
		observer.on('error', () => {});
		observer.on('message', (_channel, message) => received.push(message));
		await observer.connect();
		await observer.subscribe(chan);

		// 1) Restricted ACL user with wrong password, ready check disabled,
		// plus duplicate subscribing during connect.
		clientA = createRedisClient({
			url, autoShutdown: false,
			options: {
				username, password: 'wrong-' + id, lazyConnect: true,
				enableReadyCheck: false, disableClientInfo: true,
				maxRetriesPerRequest: 1, retryStrategy: () => null
			}
		});
		const dup = clientA.duplicate({ lazyConnect: true, retryStrategy: () => null });
		dup.on('error', () => {});
		const primaryPubAttempt = new Promise((resolve) => clientA.redis.once('connect', () => {
			clientA.redis.publish(chan, 'leaked').then(() => 'published', (err) => err).then(resolve);
		}));
		const subAttempt = new Promise((resolve) => dup.once('connect', () => {
			dup.subscribe(chan).then(() => 'subscribed', (err) => err).then(resolve);
		}));
		const setErr = clientA.redis.set(keyA, 'leaked').then(() => null, (err) => err);
		const dupConnErr = dup.connect().then(() => null, (err) => err);
		const [resolvedSetErr, resolvedPubErr, resolvedDupConnErr, resolvedSubErr] = await Promise.all([
			setErr, primaryPubAttempt, dupConnErr, subAttempt
		]);
		expect(resolvedSetErr).toBeInstanceOf(ConnectionError);
		expect(resolvedPubErr).toBeInstanceOf(ConnectionError);
		expect(resolvedPubErr).not.toBeInstanceOf(Redis.ReplyError);
		expect(resolvedDupConnErr).toBeInstanceOf(Error);
		expect(resolvedSubErr).toBeInstanceOf(ConnectionError);
		expect(resolvedSubErr).not.toBeInstanceOf(Redis.ReplyError);
		dup.disconnect();
		expect(received).toEqual([]);
		expect(await admin.redis.get(keyA)).toBeNull();

		// 2) Password-only against an open default user (nopass): must reject
		// instead of treating the driver warning as authenticated.
		clientB = createRedisClient({
			url, autoShutdown: false,
			options: {
				password: 'wrong-' + id,
				maxRetriesPerRequest: 1, retryStrategy: () => null
			}
		});
		const pwSetErr = await clientB.redis.set(keyB, 'leaked').then(() => null, (err) => err);
		expect(pwSetErr).toBeInstanceOf(ConnectionError);
		expect(await admin.redis.get(keyB)).toBeNull();

		// 3) openSubscriber() on password-only against open default: held subscribe
		// rejects promptly and retryStrategy advances to termination.
		const subRetries = [];
		clientC = createRedisClient({
			url, autoShutdown: false,
			options: {
				password: 'wrong-' + id,
				lazyConnect: true,
				maxRetriesPerRequest: 1,
				retryStrategy: (times) => { subRetries.push(times); return times >= 3 ? null : 20; }
			}
		});
		openSub = openSubscriber(clientC, 'test');
		openSub.on('error', () => {});
		const subEnded = new Promise((resolve) => openSub.once('end', resolve));
		const openSubAttempt = new Promise((resolve) => openSub.once('connect', () => {
			openSub.subscribe(chan).then(() => 'subscribed', (err) => err).then(resolve);
		}));
		void openSub.connect().catch(() => {});
		expect(await openSubAttempt).toBeInstanceOf(ConnectionError);
		await subEnded;
		expect(subRetries).toEqual([1, 2, 3]);
		expect(received).toEqual([]);
	} finally {
		try { observer?.disconnect(); } catch {}
		try { openSub?.disconnect(); } catch {}
		try { await clientA?.quit(); } catch {}
		try { await clientB?.quit(); } catch {}
		try { await clientC?.quit(); } catch {}
		try { await admin.redis.del(keyA, keyB); } catch {}
		try { if (owner) await owner.acl('DELUSER', username); } catch {}
		await admin.quit();
	}
});
