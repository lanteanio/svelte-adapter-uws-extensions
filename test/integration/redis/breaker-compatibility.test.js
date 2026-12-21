import { randomUUID } from 'node:crypto';
import { setTimeout as wait } from 'node:timers/promises';
import { expect, it } from 'vitest';
import { createTestServer } from 'svelte-adapter-uws/testing';
import { nativeTestServer } from '../helpers/capabilities.js';
import { TEST_PLATFORM_CONTRACT } from 'svelte-adapter-uws/platform-contract';
import { createBackendClient } from '../helpers/backend.js';
import { createClusterClock } from '../../../src/redis/clock.js';
import { createClockSkewSampler } from '../../../src/redis/clock-skew.js';
import { createLeader } from '../../../src/redis/leader.js';
import { createDistributedLock } from '../../../src/redis/lock.js';
import { createPublishRateAggregator } from '../../../src/redis/publish-rate.js';
import { createDistributedSession } from '../../../src/redis/session.js';
import { createCircuitBreaker } from '../../../src/shared/breaker.js';

// Let ioredis fail synchronously while constructing just this command.
// The other commands use the same connection with its normal key prefix.
function invalidPrefix(redis, command) {
	const invalid = Object.create(redis);
	invalid.options = { ...redis.options, keyPrefix: Symbol('invalid') };
	return redis[command].bind(invalid);
}

async function holdProbe(circuit) {
	circuit.failure(new Error('unavailable'));
	await expect.poll(() => circuit.state, { interval: 5 }).toBe('probing');
	return circuit.guard();
}

function expectHeld(circuit) {
	expect(circuit.state).toBe('probing');
	expect(() => circuit.guard()).toThrow(expect.objectContaining({ code: 'CIRCUIT_BROKEN' }));
}

it.runIf(nativeTestServer).each(['observer', 'open', 'probing'])('Redis operations stay available (%s)', async kind => {
	const prefix = 'int-availability:' + randomUUID() + ':';
	const client = createBackendClient({ keyPrefix: prefix });
	const observer = createBackendClient({ keyPrefix: prefix });
	const channel = prefix + 'rates';
	const server = await createTestServer();
	const reports = [];
	const circuit = createCircuitBreaker({ failureThreshold: 1, resetTimeout: kind === 'probing' ? 10 : 60_000 });
	const breaker = kind !== 'observer' ? circuit : {
		success() { reports.push('success'); },
		failure() { reports.push('failure'); }
	};
	function checkOutcome() {
		if (kind === 'probing') expectHeld(circuit);
		else if (kind === 'open') expect(circuit.state).toBe('broken');
		else {
			expect(reports).toContain('success');
			expect(reports).not.toContain('failure');
			reports.length = 0;
		}
	}
	const lock = createDistributedLock(client, { breaker, fence: true });
	const sessions = createDistributedSession(client, { breaker });
	const rates = createPublishRateAggregator(client, { channel, breaker, platformContract: TEST_PLATFORM_CONTRACT });
	const skew = createClockSkewSampler(client, { immediate: false, breaker });
	let leader, clock, release;
	try {
		await client.redis.ping();
		await observer.redis.ping();
		if (kind === 'probing') release = await holdProbe(circuit);
		if (kind === 'open') circuit.failure(new Error('another store failed'));
		await lock.withLock('item', async (_, fence) => {
			expect(fence).toBe(1);
			expect(await observer.redis.exists(observer.key('lock:item'))).toBe(1);
		});
		expect(await observer.redis.exists(observer.key('lock:item'))).toBe(0);
		checkOutcome();
		const token = await sessions.create();
		await sessions.set(token, { id: 1 });
		expect(await sessions.get(token)).toEqual({ id: 1 });
		expect(await sessions.delete(token)).toBe(true);
		checkOutcome();
		leader = createLeader(client, { breaker });
		await expect.poll(() => leader.isLeader()).toBe(true);
		expect(await leader.currentLeader()).toBe(leader.instanceId);
		checkOutcome();
		clock = createClusterClock(client, { immediate: false, breaker, leader });
		expect(await clock.sample()).toBeTypeOf('number');
		expect(JSON.parse(await observer.redis.get(observer.key('clock:leader-offset'))).o).toBeTypeOf('number');
		checkOutcome();
		expect(await skew.sample()).toBeTypeOf('number');
		checkOutcome();
		await rates.activate(server.platform);
		const slices = [];
		observer.redis.on('message', (name, value) => {
			if (name === channel) slices.push(JSON.parse(value).slice);
		});
		await observer.redis.subscribe(channel);
		await rates._broadcastNow();
		await expect.poll(() => slices.length).toBeGreaterThan(0);
		checkOutcome();
	} finally {
		await leader?.stop();
		await rates.deactivate();
		await Promise.all([clock?.stop(), skew.stop(), server.close()]);
		release?.();
		circuit.destroy();
		await Promise.all([client.quit(), observer.quit()]);
	}
});

it.each(['observer', 'void', 'probing'])('records a failed Redis operation only on its own admission (%s)', async kind => {
	const client = createBackendClient({ keyPrefix: 'int-admission:' + randomUUID() + ':' });
	const failures = [];
	const circuit = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 10 });
	const breaker = kind === 'probing' ? circuit : {
		...(kind === 'void' ? { guard() {} } : {}),
		success() {},
		failure(error) { failures.push(error); }
	};
	let release;
	try {
		const sessions = createDistributedSession(client, { breaker });
		const token = await sessions.create({ id: 2 });
		const key = client.key('sess:' + token);
		await client.redis.del(key);
		await client.redis.hset(key, 'wrong', 'type');
		release = await holdProbe(circuit);
		await expect(sessions.get(token)).rejects.toThrow(/WRONGTYPE/);
		expect(failures).toHaveLength(kind === 'probing' ? 0 : 1);
		expectHeld(circuit);
		await client.redis.del(key);
	} finally {
		release?.();
		circuit.destroy();
		await client.quit();
	}
});

it.each(['observer', 'probing'])('observes a rejected coverage SET when PEXPIRE throws (%s)', async kind => {
	const client = createBackendClient({ keyPrefix: 'int-renewal:' + randomUUID() + ':' });
	const { redis } = client;
	const circuit = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 10 });
	const failures = [];
	const breaker = kind === 'probing' ? circuit : { success() {}, failure(err) { failures.push(err); } };
	const sessions = createDistributedSession(client, { breaker });
	const { set, pexpire } = redis;
	let release;
	try {
		await redis.ping();
		release = await holdProbe(circuit);
		// Redis rejects PX 0 after the driver has already refused PEXPIRE.
		redis.set = (key, value, nx, px) => set.call(redis, key, value, nx, px, 0);
		redis.pexpire = invalidPrefix(redis, 'pexpire');
		await expect(sessions.set('item', {})).rejects.toThrow(/symbol/i);
		expect(await redis.exists(client.key('sess:item'))).toBe(0);
		expect(failures.map(err => err.message)).toEqual(kind === 'observer' ? [expect.stringMatching(/symbol/i)] : []);
		redis.set = set;
		redis.pexpire = pexpire;
		await sessions.set('item', { retry: true });
		expect(await redis.get(client.key('sess:item'))).toBe('{"retry":true}');
		expectHeld(circuit);
	} finally {
		release?.();
		circuit.destroy();
		await client.quit();
	}
});

it.each(['observer', 'probing'])('checks coverage again after EXISTS throws (%s)', async kind => {
	const client = createBackendClient({ keyPrefix: 'int-coverage:' + randomUUID() + ':' });
	const { redis } = client;
	const circuit = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 10 });
	const failures = [];
	const breaker = kind === 'probing' ? circuit : { success() {}, failure(err) { failures.push(err); } };
	const sessions = createDistributedSession(client, { breaker, ttlMs: 60_000 });
	const key = client.key('sess:identity:v1:legacy-active');
	const { exists } = redis;
	let release;
	try {
		await redis.ping();
		release = await holdProbe(circuit);
		redis.exists = invalidPrefix(redis, 'exists');
		await expect(sessions.set('item', {})).rejects.toThrow(/symbol/i);
		redis.exists = exists;
		expect(await redis.exists(client.key('sess:item'))).toBe(0);
		expect(failures.map(err => err.message)).toEqual(kind === 'observer' ? [expect.stringMatching(/symbol/i)] : []);
		expect(await redis.del(key)).toBe(1);
		// Pass the store's one-second check interval, well before renewal.
		await wait(1050);
		await sessions.set('item', { retry: true });
		await expect.poll(() => redis.pttl(key)).toBeGreaterThan(60_000);
		expectHeld(circuit);
	} finally {
		release?.();
		circuit.destroy();
		await client.quit();
	}
});

it('observes a failed marker GET when the paired coverage EXISTS throws', async () => {
	const client = createBackendClient({ keyPrefix: 'int-marker:' + randomUUID() + ':' });
	const { redis } = client;
	const circuit = createCircuitBreaker({ failureThreshold: 1 });
	const sessions = createDistributedSession(client, { breaker: circuit, forgetIdentity: data => data.owner });
	const key = client.key('sess:identity:v1:legacy');
	try {
		await redis.hset(key, 'wrong', 'type');
		redis.exists = invalidPrefix(redis, 'exists');
		await expect(sessions.purgeUser('tenant', 'user')).rejects.toMatchObject({
			erasureIndexIncomplete: true, cause: { message: expect.stringMatching(/symbol/i) }
		});
		expect(circuit.state).toBe('broken');
		await redis.del(key);
	} finally {
		circuit.destroy();
		await client.quit();
	}
});

it.each([
	['healthy', 'hit', 'void'],
	['healthy', 'error', 'void'],
	['probing', 'hit', 'void'],
	['probing', 'error', 'void'],
	['healthy', 'hit', 'state'],
	['probing', 'error', 'token']
])('ignores a late %s admission on a Redis %s (%s guard)', async (initial, outcome, wrapper) => {
	// Queue the session GET behind BLPOP on the same connection and slot.
	const keyPrefix = '{int-delayed-' + randomUUID() + '}:';
	const client = createBackendClient({ keyPrefix });
	const peer = createBackendClient({ keyPrefix });
	const circuit = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 10 });
	const breaker = wrapper === 'void' ? { ...circuit, guard(key) { circuit.guard(key); } } : {
		success: circuit.success,
		failure: circuit.failure,
		get state() { return wrapper === 'state' ? circuit.state : undefined; },
		guard(key) {
			const token = circuit.guard(key);
			if (wrapper === 'token') return token;
		}
	};
	const sessions = createDistributedSession(client, { breaker, refreshOnGet: false });
	const key = client.key('sess:item');
	const queue = client.key('queue');
	let release;
	try {
		await client.redis.ping();
		if (outcome === 'error') await peer.redis.hset(key, 'wrong', 'type');
		else await peer.redis.set(key, '{"id":1}');
		if (initial === 'probing') {
			circuit.failure();
			await expect.poll(() => circuit.state, { interval: 5 }).toBe('probing');
		}
		const pending = Promise.allSettled([client.redis.blpop(queue, 3), sessions.get('item')]);
		if (initial === 'probing') expectHeld(circuit);
		release = await holdProbe(circuit);
		await peer.redis.rpush(queue, 'go');
		const [blocked, read] = await pending;
		expect(blocked).toEqual({ status: 'fulfilled', value: [queue, 'go'] });
		if (outcome === 'error') expect(read).toMatchObject({ status: 'rejected', reason: { message: expect.stringMatching(/WRONGTYPE/) } });
		else expect(read).toEqual({ status: 'fulfilled', value: { id: 1 } });
		expectHeld(circuit);
		release();
		// The wrapper can still take and decide its own probe.
		if (outcome === 'error') {
			await expect(sessions.get('item')).rejects.toThrow(/WRONGTYPE/);
			expect(circuit.state).toBe('broken');
		} else {
			expect(await sessions.get('item')).toEqual({ id: 1 });
			expect(circuit.state).toBe('healthy');
		}
	} finally {
		release?.();
		circuit.destroy();
		await peer.redis.del(key);
		await Promise.all([client.quit(), peer.quit()]);
	}
});
