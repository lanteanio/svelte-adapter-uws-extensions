import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import { createBackendClient, resetBackendKeys } from '../helpers/backend.js';
import { createTopicBroadcast } from '../../../src/redis/topic-broadcast.js';
import { createCircuitBreaker } from '../../../src/shared/breaker.js';
import { setRuntimeEnv, resetRuntimeEnv } from '../../../src/shared/runtime.js';

it('keeps both broadcasters live when their wall clocks differ by more than the presence TTL', async () => {
	const options = { keyPrefix: 'int-topic-broadcast:' };
	const first = createBackendClient(options), second = createBackendClient(options);
	const key = first.key('{topic-broadcast}:instances');
	const peer = createTopicBroadcast(first, { heartbeat: 60000, presenceTtlMs: 30000 });
	const origin = createTopicBroadcast(second, { heartbeat: 60000, presenceTtlMs: 30000 });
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
	const releaseSubscribe = Promise.withResolvers();
	const duplicate = first.duplicate.bind(first);
	first.duplicate = (...args) => {
		const sub = duplicate(...args);
		// Intercept subscribe after openSubscriber installs its guarded wrapper on
		// both standalone and Cluster clients without recursing into guardSubscriber.
		const origSubscribe = sub.subscribe.bind(sub);
		let guardedSubscribe = null;
		Object.defineProperty(sub, 'subscribe', {
			configurable: true,
			get() {
				if (!guardedSubscribe) return origSubscribe;
				return async (...channels) => {
					await releaseSubscribe.promise;
					return guardedSubscribe(...channels);
				};
			},
			set(fn) { guardedSubscribe = fn.bind(sub); }
		});
		return sub;
	};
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
		releaseSubscribe.resolve();
		await new Promise(resolve => setTimeout(resolve, 150));
		expect(served).toBe(1);
	} finally {
		releaseSubscribe.resolve();
		await Promise.all([origin.destroy(), peer.destroy()]);
		await Promise.all([first.quit(), second.quit()]);
	}
});
