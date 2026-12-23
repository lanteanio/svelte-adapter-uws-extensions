import { describe, it, expect, beforeEach, afterEach, vi } from 'vitest';
import { once } from 'node:events';
import { WebSocket } from 'ws';
import { createTestServer } from 'svelte-adapter-uws/testing';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { createTopicBroadcast } from '../../src/redis/topic-broadcast.js';
import { resetRuntimeEnv, setRuntimeEnv } from '../../src/shared/runtime.js';
import { createCircuitBreaker } from '../../src/shared/breaker.js';
import { SUBSCRIBER_RESTORED } from '../../src/shared/redis-subscriber.js';
import { installSteppedClock } from '../helpers/stepped-clock.js';
import { captureRegistered } from '../helpers/diagnostic-line.js';
import { EXTENSIONS_ERROR_IDS } from '../../src/error-registry.js';

/** Flush pending microtasks + immediates so sync mock-redis pub/sub + async handlers settle. */
const flush = () => new Promise((r) => setImmediate(r));

/** A handler that serves a fixed set of per-subscriber outcomes for one instance. */
function serve(outcomes) {
	return async () => outcomes;
}

describe('redis topic-broadcast coordinator', () => {
	let client;
	/** @type {any[]} */
	let coordinators;

	beforeEach(() => {
		client = mockRedisClient('app:');
		coordinators = [];
	});

	afterEach(async () => {
		for (const c of coordinators) await c.destroy();
	});

	function make(opts) {
		const c = createTopicBroadcast(client, opts);
		coordinators.push(c);
		return c;
	}

	it('returns only the local serve when no other instance is live', async () => {
		const origin = make();
		origin.onRequest(serve([{ ok: true, reply: 'A' }]));
		await flush();
		const out = await origin.broadcast('room', 'ping', { n: 1 });
		expect(out).toEqual([{ ok: true, reply: 'A' }]);
	});

	it('aggregates local + remote replies across two instances', async () => {
		const origin = make();
		const remote = make();
		origin.onRequest(serve([{ ok: true, reply: 'origin' }]));
		remote.onRequest(serve([{ ok: true, reply: 'remote-1' }, { ok: true, reply: 'remote-2' }]));
		await flush();

		const out = await origin.broadcast('room', 'ping', null, { timeoutMs: 5000 });
		const replies = out.filter((o) => o.ok).map((o) => o.reply).sort();
		expect(replies).toEqual(['origin', 'remote-1', 'remote-2']);
		expect(out.length).toBe(3);
	});

	it.each(['local', 'remote', 'delayed local'])('retains the %s subscriber results when one socket never replies', async where => {
		const server = await createTestServer();
		const sockets = [];
		try {
			for (const respond of [true, false]) {
				const socket = new WebSocket(server.wsUrl);
				sockets.push(socket);
				await once(socket, 'open');
				const subscribed = once(socket, 'message');
				socket.send(JSON.stringify({ type: 'subscribe', topic: 'room', ref: 1 }));
				expect(JSON.parse((await subscribed)[0]).type).toBe('subscribed');
				socket.on('message', raw => {
					const message = JSON.parse(raw);
					if (respond && message.type === 'request') {
						socket.send(JSON.stringify({ type: 'reply', ref: message.ref, data: 'ok' }));
					}
				});
			}
			const origin = make();
			const host = where === 'remote' ? make() : origin;
			host.onRequest(async (...args) => {
				if (where === 'delayed local') await new Promise(resolve => setTimeout(resolve, 30));
				return server.platform.requestTopic(...args);
			});
			await flush();
			const replies = await origin.broadcast('room', 'ping', null, { timeoutMs: 300 });
			expect(replies).toHaveLength(2);
			expect(replies).toContainEqual({ ok: true, reply: 'ok' });
			expect(replies).toContainEqual(expect.objectContaining({ ok: false }));
		} finally {
			for (const socket of sockets) socket.terminate();
			await server.close();
		}
	});

	it('still reaches a live instance that is absent from the presence set (no cold-start drop)', async () => {
		const origin = make();
		const remote = make();
		origin.onRequest(serve([{ ok: true, reply: 'o' }]));
		remote.onRequest(serve([{ ok: true, reply: 'r-late' }]));
		await flush();
		// Simulate the remote's presence write not having landed yet: it is
		// subscribed to the channel but absent from the presence set. The origin
		// must still PUBLISH (presence gates only when-to-stop, never whether-to-ask)
		// so the remote receives the broadcast and its reply is collected.
		const presenceKey = client.key('{topic-broadcast}:instances');
		await client.redis.zrem(presenceKey, remote.instanceId);

		const out = await origin.broadcast('room', 'ping', null, { timeoutMs: 5000 });
		const replies = out.filter((o) => o.ok).map((o) => o.reply).sort();
		expect(replies).toEqual(['o', 'r-late']); // remote NOT dropped despite absent presence
	});

	it('collects only the first reply from a responder during the discovery window', async () => {
		const origin = make();
		const peer = make();
		origin.onRequest(serve([]));
		peer.onRequest(serve(['remote']));
		await flush();
		const key = client.key('{topic-broadcast}:instances');
		expect(await client.redis.pttl(key)).toBeGreaterThan(0);
		await client.redis.zrem(key, peer.instanceId);
		const publish = client.redis.publish.bind(client.redis);
		client.redis.publish = async (channel, payload) => {
			if (JSON.parse(payload).k === 'trep') await publish(channel, payload);
			return publish(channel, payload);
		};
		expect(await origin.broadcast('room', 'ping')).toEqual(['remote']);
	});

	it('refuses a per-call timeout above the supported timer ceiling', async () => {
		await expect(make().broadcast('room', 'ping', null, { timeoutMs: 2 ** 31 })).rejects.toThrow();
	});

	describe('readiness', () => {
		beforeEach(() => vi.useFakeTimers());
		afterEach(() => vi.useRealTimers());

		function holdPresence() {
			const gate = Promise.withResolvers();
			const define = client.redis.defineCommand.bind(client.redis);
			client.redis.defineCommand = (name, options) => {
				define(name, options);
				if (options.lua.includes('ZADD')) vi.spyOn(client.redis, name).mockImplementationOnce(() => gate.promise);
			};
			return gate;
		}

		it('shares the subscription deadline and can retry a stalled attempt', async () => {
			const old = Promise.withResolvers();
			const sub = client.duplicate();
			sub.subscribe = () => old.promise;
			const duplicate = vi.spyOn(client, 'duplicate').mockReturnValueOnce(sub);
			const peer = make({ requestTimeoutMs: 40 });
			const first = peer.ready();
			expect(peer.ready()).toBe(first);
			expect(peer.onRequest(serve([]))).toBeUndefined();
			await vi.advanceTimersByTimeAsync(40);
			await expect(first).rejects.toMatchObject({ code: 'OPERATION_TIMEOUT', ms: 40 });
			await peer.ready();
			old.reject(new Error('late refusal'));
			await vi.advanceTimersByTimeAsync(0);
			expect(duplicate).toHaveBeenCalledTimes(2);
			expect(await client.redis.zrange(client.key('{topic-broadcast}:instances'), 0, -1)).toEqual([peer.instanceId]);
		});

		it('uses one deadline for subscription and presence even with a shorter heartbeat', async () => {
			const sub = client.duplicate();
			const subscribed = Promise.withResolvers();
			sub.subscribe = () => subscribed.promise;
			vi.spyOn(client, 'duplicate').mockReturnValueOnce(sub);
			const gate = holdPresence();
			const peer = make({ requestTimeoutMs: 40, heartbeat: 10 });
			const ready = peer.ready();
			await vi.advanceTimersByTimeAsync(25);
			subscribed.resolve(1);
			await vi.advanceTimersByTimeAsync(15);
			await expect(ready).rejects.toMatchObject({ code: 'OPERATION_TIMEOUT' });
			gate.reject(new Error('late write'));
			await peer.ready();
		});

		it('keeps the readiness deadline when every acknowledgement is too old', async () => {
			setRuntimeEnv({ clock: { monotonic: () => performance.now() } });
			try {
				const define = client.redis.defineCommand.bind(client.redis);
				let writes = 0;
				client.redis.defineCommand = (name, options) => {
					define(name, options);
					if (!options.lua.includes('ZADD')) return;
					const run = client.redis[name].bind(client.redis);
					client.redis[name] = async (...args) => {
						writes++;
						const reply = await run(...args);
						await new Promise(resolve => setTimeout(resolve, 35));
						return reply;
					};
				};
				const peer = make({ heartbeat: 10, requestTimeoutMs: 85 });
				const ready = peer.ready();
				await vi.advanceTimersByTimeAsync(85);
				await expect(ready).rejects.toMatchObject({ code: 'OPERATION_TIMEOUT', ms: 85 });
				expect(writes).toBe(3);
				await peer.destroy();
				await vi.advanceTimersByTimeAsync(50);
				expect(writes).toBe(3);
			} finally { resetRuntimeEnv(); }
		});

		it('keeps restored presence when the old connection finally acknowledges its write', async () => {
			const sub = client.duplicate();
			vi.spyOn(client, 'duplicate').mockReturnValueOnce(sub);
			const gate = holdPresence();
			const peer = make();
			const ready = peer.ready();
			await vi.advanceTimersByTimeAsync(0);
			sub._listeners.get('close')();
			sub._listeners.get(SUBSCRIBER_RESTORED)();
			await ready;
			gate.resolve(1);
			await vi.advanceTimersByTimeAsync(0);
			expect(await client.redis.zrange(client.key('{topic-broadcast}:instances'), 0, -1)).toEqual([peer.instanceId]);
		});

		it('releases the only probe on shutdown even with a stuck presence removal', async () => {
			const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 10 });
			try {
				breaker.failure(new Error('offline'));
				await vi.advanceTimersByTimeAsync(10);
				const gate = holdPresence();
				const peer = make({ breaker, requestTimeoutMs: 40 });
				const ready = peer.ready();
				await vi.advanceTimersByTimeAsync(0);
				expect(() => breaker.guard()).toThrow();
				const removal = vi.spyOn(client.redis, 'eval').mockImplementationOnce(() => new Promise(() => {}));
				const closing = peer.destroy();
				expect(removal).toHaveBeenCalledOnce();
				const release = breaker.guard();
				await expect(ready).rejects.toMatchObject({ code: 'TOPIC_BROADCAST_DESTROYED' });
				await expect(peer.ready()).rejects.toMatchObject({ code: 'TOPIC_BROADCAST_DESTROYED' });
				await vi.advanceTimersByTimeAsync(40);
				await closing;
				gate.resolve(1);
				await vi.advanceTimersByTimeAsync(0);
				expect(breaker.state).toBe('probing');
				expect(() => breaker.guard()).toThrow();
				release();
			} finally { breaker.destroy(); }
		});

		it.each([0, 20])('rejects a stalled probe with probeTimeout=%i and ignores its late success', async probeTimeout => {
			const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 10, probeTimeout });
			try {
				breaker.failure(new Error('offline'));
				await vi.advanceTimersByTimeAsync(10);
				const gate = holdPresence();
				const peer = make({ breaker, requestTimeoutMs: 40 });
				const ready = peer.ready();
				await vi.advanceTimersByTimeAsync(probeTimeout || 40);
				expect(breaker.state).toBe('broken');
				gate.resolve(1);
				await expect(ready).rejects.toMatchObject({ code: probeTimeout ? 'CONNECTION_FAILED' : 'OPERATION_TIMEOUT' });
				expect(breaker.state).toBe('broken');
				await vi.advanceTimersByTimeAsync(10);
				await peer.ready();
				expect(breaker.state).toBe('healthy');
			} finally { breaker.destroy(); }
		});

		it('does not confirm a new subscription with a previous connection\'s presence reply', async () => {
			const sub = client.duplicate();
			vi.spyOn(client, 'duplicate').mockReturnValueOnce(sub);
			const gate = holdPresence();
			const peer = make({ heartbeat: 10 });
			const done = vi.fn();
			const ready = peer.ready().then(done);
			await vi.advanceTimersByTimeAsync(0);
			sub._listeners.get('close')();
			gate.resolve(1);
			await vi.advanceTimersByTimeAsync(50);
			expect(done).not.toHaveBeenCalled();
			expect(await client.redis.zrange(client.key('{topic-broadcast}:instances'), 0, -1)).toEqual([]);
			sub._listeners.get(SUBSCRIBER_RESTORED)();
			await ready;
			expect(await client.redis.zrange(client.key('{topic-broadcast}:instances'), 0, -1)).toEqual([peer.instanceId]);
		});

		it('rejects a terminal disconnect and a synchronous connection failure', async () => {
			const sub = client.duplicate();
			sub.subscribe = () => new Promise(() => {});
			vi.spyOn(client, 'duplicate').mockReturnValueOnce(sub).mockImplementationOnce(() => { throw new Error('unavailable'); });
			const peer = make();
			const ready = peer.ready();
			sub._listeners.get('end')();
			await expect(ready).rejects.toMatchObject({ code: 'CONNECTION_FAILED' });
			await expect(peer.ready()).rejects.toThrow('unavailable');
			await peer.ready();
		});
	});

	describe('whole broadcast deadline', () => {
		beforeEach(() => {
			vi.useFakeTimers();
			setRuntimeEnv({ clock: { monotonic: () => performance.now() } });
		});
		afterEach(() => { resetRuntimeEnv(); vi.useRealTimers(); });

		it('keeps the entire local reply budget and reserves transport time only for peers', async () => {
			const origin = make(), peer = make();
			const reply = (_topic, _event, _data, { timeoutMs }) => new Promise(resolve => {
				setTimeout(() => resolve(['reply']), 220);
				setTimeout(() => resolve(['timeout']), timeoutMs);
			});
			origin.onRequest(reply);
			peer.onRequest(reply);
			await vi.advanceTimersByTimeAsync(0);
			const result = origin.broadcast('room', 'ping', null, { timeoutMs: 250 });
			await vi.advanceTimersByTimeAsync(251);
			expect(await result).toEqual(['reply', 'timeout']);
		});

		it.each([12, 70])('keeps early local replies when socket setup takes %i ms', async setup => {
			const origin = make(), peer = make();
			origin.onRequest((_topic, _event, _data, { timeoutMs }) => {
				const first = Promise.resolve('reply');
				vi.advanceTimersByTime(setup); // Synchronous work sending to other subscribers.
				const last = new Promise(resolve => setTimeout(() => resolve('timeout'), timeoutMs));
				return Promise.all([first, last]);
			});
			const late = Promise.withResolvers();
			peer.onRequest(() => late.promise);
			await vi.advanceTimersByTimeAsync(0);
			setTimeout(() => late.resolve(['late']), 205);
			const result = origin.broadcast('room', 'ping', null, { timeoutMs: 200 });
			await vi.advanceTimersByTimeAsync(275);
			expect(await result).toEqual(['reply', 'timeout']);
		});

		it.each([[75, 151], [100, 176], [1000, 1076]])('bounds local timer settlement for a %i ms timeout', async (timeoutMs, limit) => {
			const origin = make();
			origin.onRequest(() => {
				vi.advanceTimersByTime(75);
				return new Promise(() => {});
			});
			await vi.advanceTimersByTimeAsync(0);
			const start = performance.now();
			const elapsed = origin.broadcast('room', 'ping', null, { timeoutMs }).then(() => performance.now() - start);
			await vi.advanceTimersByTimeAsync(limit + 1);
			expect(await elapsed).toBe(limit);
		});

		it('allows a rounded socket timer to finish after a fractional deadline', async () => {
			const origin = make();
			origin.onRequest((_topic, _event, _data, { timeoutMs }) => {
				expect(timeoutMs).toBe(31);
				const early = Promise.resolve('ready');
				const last = new Promise(resolve => setTimeout(() => resolve('timeout'), timeoutMs + 2));
				return Promise.all([early, last]);
			});
			const result = origin.broadcast('room', 'ping', null, { timeoutMs: 31.99 });
			await vi.advanceTimersByTimeAsync(65);
			expect(await result).toEqual(['ready', 'timeout']);
		});

		it('bounds an unresponsive local handler that used the socket timeout', async () => {
			const origin = make();
			origin.onRequest((_topic, _event, _data, { timeoutMs }) => new Promise(resolve => setTimeout(() => resolve(['late']), timeoutMs * 3)));
			const start = performance.now();
			const result = origin.broadcast('room', 'ping', null, { timeoutMs: 100 }).then(r => [r, performance.now() - start]);
			await vi.advanceTimersByTimeAsync(301);
			const [replies, elapsed] = await result;
			expect(replies).toEqual([]);
			expect(elapsed).toBeLessThanOrEqual(201);
		});

		it('does not reintroduce a departed peer while settling a previous local request', async () => {
			const origin = make(), old = make(), current = make();
			old.onRequest(serve(['old']));
			current.onRequest(serve(['current']));
			origin.onRequest((_topic, event, _data, { timeoutMs }) => {
				if (event !== 'first') return Promise.resolve([]);
				vi.advanceTimersByTime(75);
				return new Promise(resolve => setTimeout(() => resolve(['first']), timeoutMs));
			});
			await vi.advanceTimersByTimeAsync(0);
			const run = client.redis.eval.bind(client.redis);
			let fail = true;
			client.redis.eval = async (script, ...args) => {
				if (fail && String(script).endsWith("'+inf')")) throw new Error('NOPERM');
				return run(script, ...args);
			};
			const began = performance.now();
			const first = origin.broadcast('room', 'first', null, { timeoutMs: 200 });
			await vi.advanceTimersByTimeAsync(0);
			await vi.advanceTimersByTimeAsync(205 - (performance.now() - began));
			expect(performance.now() - began).toBe(205);
			await old.destroy();
			fail = false;
			const second = origin.broadcast('room', 'second', null, { timeoutMs: 500 });
			await vi.advanceTimersByTimeAsync(80);
			expect(await second).toEqual(['current']);
			expect(await first).toContain('old');
			fail = true;
			const start = performance.now();
			const third = origin.broadcast('room', 'last', null, { timeoutMs: 500 }).then(() => performance.now() - start);
			await vi.advanceTimersByTimeAsync(501);
			expect(await third).toBeLessThan(50);
		});

		it('keeps peer replies when the local handler misses the deadline', async () => {
			const origin = make({ requestTimeoutMs: 10 }), peer = make();
			const local = Promise.withResolvers();
			origin.onRequest(() => local.promise);
			peer.onRequest(serve(['peer']));
			await vi.advanceTimersByTimeAsync(0);
			const done = vi.fn();
			const result = origin.broadcast('room', 'ping').then(done);
			await vi.advanceTimersByTimeAsync(9);
			expect(done).not.toHaveBeenCalled();
			// The fake clock charges 1 ms for the turn that empties the socket.
			await vi.advanceTimersByTimeAsync(2);
			expect(done).toHaveBeenCalledWith(['peer']);
			local.resolve(['late']);
			await result;
			expect(done).toHaveBeenCalledOnce();
		});

		it('returns available replies at the deadline even during stalled presence discovery', async () => {
			const origin = make(), peer = make();
			origin.onRequest(serve(['local']));
			peer.onRequest(serve(['peer']));
			await vi.advanceTimersByTimeAsync(0);
			const lookup = Promise.withResolvers();
			const read = vi.spyOn(client.redis, 'eval').mockImplementationOnce(() => lookup.promise);
			const done = vi.fn();
			origin.broadcast('room', 'ping', null, { timeoutMs: 10 }).then(done);
			await vi.advanceTimersByTimeAsync(11);
			expect(read).toHaveBeenCalledOnce();
			expect(done).toHaveBeenCalledWith(['local', 'peer']);
			lookup.resolve([]);
			await vi.advanceTimersByTimeAsync(100);
			expect(done).toHaveBeenCalledOnce();
		});

		it.each(['local', 'remote'])('keeps the settled %s socket results when the event loop stalls past the deadline', async where => {
			let elapsed = 0;
			setRuntimeEnv({ clock: { monotonic: () => elapsed } });
			const origin = make({ requestTimeoutMs: 20 });
			const host = where === 'local' ? origin : make();
			const replies = [{ ok: true, reply: 'ready' }, { ok: false, error: 'timeout' }];
			host.onRequest(async () => {
				await new Promise(resolve => setTimeout(resolve, 16));
				elapsed += 21;
				return replies;
			});
			await vi.advanceTimersByTimeAsync(0);
			const result = origin.broadcast('room', 'ping');
			await vi.advanceTimersByTimeAsync(20);
			expect(await result).toEqual(replies);
		});

		it('collects peer replies that were in the socket when the event loop stalled past the deadline', async () => {
			const origin = make({ requestTimeoutMs: 1000 });
			origin.onRequest(serve(['local']));
			const peers = ['a', 'b'].map(reply => {
				const peer = make();
				peer.onRequest(serve([reply]));
				return peer;
			});
			await vi.advanceTimersByTimeAsync(0);
			// Hold the replies back as an unread socket does, and deliver them
			// in the turn after the overdue deadline timer.
			const publish = client.redis.publish.bind(client.redis);
			const unread = [];
			client.redis.publish = async (channel, payload) => JSON.parse(payload).k === 'trep'
				? void unread.push(() => publish(channel, payload)) : publish(channel, payload);
			const out = origin.broadcast('room', 'ping');
			setTimeout(() => setImmediate(() => { for (const read of unread) read(); }), 999);
			await vi.advanceTimersByTimeAsync(1001);
			expect(peers).toHaveLength(2);
			expect((await out).sort()).toEqual(['a', 'b', 'local']);
		});

		describe('when the presence read fails every time', () => {
			beforeEach(() => {
				const run = client.redis.eval.bind(client.redis);
				client.redis.eval = async (script, ...args) => {
					if (String(script).endsWith("'+inf')")) throw new Error('NOPERM');
					return run(script, ...args);
				};
			});

			async function timed(origin, timeoutMs = 2000) {
				const started = performance.now();
				const out = origin.broadcast('room', 'ping', null, { timeoutMs }).then(replies => [replies, performance.now() - started]);
				await vi.advanceTimersByTimeAsync(timeoutMs + 1);
				return out;
			}

			it('waits out the budget once, then ends with the last peer that answered before', async () => {
				const origin = make(), peer = make();
				origin.onRequest(serve(['local']));
				peer.onRequest(async () => {
					await new Promise(resolve => setTimeout(resolve, 150));
					return ['peer'];
				});
				await vi.advanceTimersByTimeAsync(0);
				const [first, waited] = await timed(origin);
				expect(first).toEqual(['local', 'peer']);
				expect(waited).toBeGreaterThanOrEqual(2000);
				for (let i = 0; i < 3; i++) {
					const [replies, took] = await timed(origin);
					expect(replies).toEqual(['local', 'peer']);
					expect(took).toBeLessThan(200);
				}
			});

			it('takes the short grace period once it knows that nobody else answers', async () => {
				const origin = make();
				origin.onRequest(serve(['local']));
				await vi.advanceTimersByTimeAsync(0);
				expect((await timed(origin))[1]).toBeGreaterThanOrEqual(2000);
				expect((await timed(origin))[1]).toBeLessThan(60);
				// A wait of 2 s says nothing about a call that allows 5 s.
				expect((await timed(origin, 5000))[1]).toBeGreaterThanOrEqual(5000);
			});

			it('discovers a peer that joins later once presenceTtlMs elapses despite steady traffic', async () => {
				const origin = make({ heartbeat: 1000, presenceTtlMs: 3000 });
				origin.onRequest(serve(['local']));
				await vi.advanceTimersByTimeAsync(0);
				const [initial, waited] = await timed(origin, 500);
				expect(initial).toEqual(['local']);
				expect(waited).toBeGreaterThanOrEqual(500);
				// Steady traffic before presenceTtlMs expires must not slide knownAt forever.
				await vi.advanceTimersByTimeAsync(1000);
				expect((await timed(origin, 500))[1]).toBeLessThan(60);
				await vi.advanceTimersByTimeAsync(1000);
				expect((await timed(origin, 500))[1]).toBeLessThan(60);
				const peer = make({ heartbeat: 1000, presenceTtlMs: 3000 });
				peer.onRequest(async () => {
					await new Promise(resolve => setTimeout(resolve, 150));
					return ['peer'];
				});
				await vi.advanceTimersByTimeAsync(0);
				const [rediscovered, fullWait] = await timed(origin, 500);
				expect(rediscovered).toEqual(['local', 'peer']);
				expect(fullWait).toBeGreaterThanOrEqual(500);
				const [fast, took] = await timed(origin, 500);
				expect(fast).toEqual(['local', 'peer']);
				expect(took).toBeLessThan(200);
			});

			it('does not cache an empty peer list when publish itself fails', async () => {
				const origin = make(), peer = make();
				origin.onRequest(serve(['local']));
				peer.onRequest(async () => {
					await new Promise(resolve => setTimeout(resolve, 150));
					return ['peer'];
				});
				await vi.advanceTimersByTimeAsync(0);
				vi.spyOn(client.redis, 'publish').mockRejectedValueOnce(new Error('offline'));
				const [failed] = await timed(origin, 500);
				expect(failed).toEqual(['local']);
				const [recovered, waited] = await timed(origin, 500);
				expect(recovered).toEqual(['local', 'peer']);
				expect(waited).toBeGreaterThanOrEqual(500);
			});

			it('does not poison knownPeers for a full timeoutMs when a slow publish consumes most of the budget', async () => {
				const origin = make(), peer = make();
				origin.onRequest(serve(['local']));
				peer.onRequest(async () => {
					await new Promise(resolve => setTimeout(resolve, 150));
					return ['peer'];
				});
				await vi.advanceTimersByTimeAsync(0);
				const origPublish = client.redis.publish.bind(client.redis);
				vi.spyOn(client.redis, 'publish').mockImplementationOnce(async (ch, msg) => {
					await new Promise(resolve => setTimeout(resolve, 950));
					return origPublish(ch, msg);
				});
				// First broadcast spends 950 ms in publish, leaving only 50 ms for the 150 ms peer.
				const [first] = await timed(origin, 1000);
				expect(first).toEqual(['local']);
				// Next 1000 ms broadcast must NOT cut off at 50 ms grace; it must wait and receive peer.
				const [second, waited] = await timed(origin, 1000);
				expect(second).toEqual(['local', 'peer']);
				expect(waited).toBeGreaterThanOrEqual(1000);
			});

			it('recalls known peers on subsequent same-timeout calls despite normal publish RTT', async () => {
				const origin = make(), peer = make();
				origin.onRequest(serve(['local']));
				peer.onRequest(async () => {
					await new Promise(resolve => setTimeout(resolve, 150));
					return ['peer'];
				});
				await vi.advanceTimersByTimeAsync(0);
				const origPublish = client.redis.publish.bind(client.redis);
				vi.spyOn(client.redis, 'publish').mockImplementation(async (ch, msg) => {
					await new Promise(resolve => setTimeout(resolve, 5));
					return origPublish(ch, msg);
				});
				const [first, waited] = await timed(origin, 1000);
				expect(first).toEqual(['local', 'peer']);
				expect(waited).toBeGreaterThanOrEqual(1000);
				const [second, took] = await timed(origin, 1000);
				expect(second).toEqual(['local', 'peer']);
				expect(took).toBeLessThan(300);
			});

			it('does not downgrade knownFor when a shorter fallback finishes after a successful presence read', async () => {
				// Use a fresh client so we can toggle presence read failures deterministically.
				const freshClient = mockRedisClient('downgrade:');
				const freshEval = freshClient.redis.eval.bind(freshClient.redis);
				let failReads = true;
				freshClient.redis.eval = async (script, ...args) => {
					if (failReads && String(script).endsWith("'+inf')")) throw new Error('NOPERM');
					return freshEval(script, ...args);
				};
				const origin = createTopicBroadcast(freshClient);
				const peer = createTopicBroadcast(freshClient);
				coordinators.push(origin, peer);
				origin.onRequest(serve(['local']));
				peer.onRequest(async () => {
					await new Promise(resolve => setTimeout(resolve, 120));
					return ['peer'];
				});
				await vi.advanceTimersByTimeAsync(0);
				// Broadcast 1 (200 ms) hits presence failure; Broadcast 2 reads presence cleanly at t=50 ms.
				const b1 = origin.broadcast('room', 'ping', null, { timeoutMs: 200 });
				await vi.advanceTimersByTimeAsync(50);
				failReads = false;
				const b2 = origin.broadcast('room', 'ping', null, { timeoutMs: 2000 });
				await vi.advanceTimersByTimeAsync(200);
				await b1;
				expect(await b2).toEqual(['local', 'peer']);

				// Subsequent 5000 ms broadcast during another presence failure must keep knownFor=Infinity
				// and finish once the known peer answers (~120 ms) rather than waiting the full 5000 ms.
				failReads = true;
				const started = performance.now();
				const b3 = origin.broadcast('room', 'ping', null, { timeoutMs: 5000 }).then(r => [r, performance.now() - started]);
				await vi.advanceTimersByTimeAsync(5001);
				const [replies, took] = await b3;
				expect(replies).toEqual(['local', 'peer']);
				expect(took).toBeLessThan(300);
			});
		});

		it('waits for the peers of the last successful presence read when one read fails', async () => {
			const origin = make(), peer = make();
			origin.onRequest(serve(['local']));
			peer.onRequest(async () => {
				await new Promise(resolve => setTimeout(resolve, 150));
				return ['peer'];
			});
			await vi.advanceTimersByTimeAsync(0);
			const first = origin.broadcast('room', 'ping', null, { timeoutMs: 2000 });
			await vi.advanceTimersByTimeAsync(151);
			expect(await first).toEqual(['local', 'peer']);
			const lost = async () => { throw new Error('offline'); };
			vi.spyOn(client.redis, 'eval').mockImplementationOnce(lost).mockImplementationOnce(lost);
			const second = origin.broadcast('room', 'ping', null, { timeoutMs: 2000 });
			await vi.advanceTimersByTimeAsync(151);
			expect(await second).toEqual(['local', 'peer']);
		});

		it('waits for listed peers after the publish takes the only recovery probe', async () => {
			const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 30 });
			try {
				const origin = make({ breaker }), peer = make();
				origin.onRequest(serve(['local']));
				peer.onRequest(async () => {
					await new Promise(resolve => setTimeout(resolve, 150));
					return ['peer'];
				});
				await vi.advanceTimersByTimeAsync(0);
				breaker.failure(new Error('down'));
				await vi.advanceTimersByTimeAsync(30);
				const done = vi.fn();
				origin.broadcast('room', 'ping', null, { timeoutMs: 1000 }).then(done);
				await vi.advanceTimersByTimeAsync(150);
				expect(done).toHaveBeenCalledWith(['local', 'peer']);
				expect(breaker.state).toBe('healthy');
			} finally { breaker.destroy(); }
		});

		it('advertises only subscribed peers and discovers them when the origin can send', async () => {
			const key = client.key('{topic-broadcast}:instances');
			const duplicate = client.duplicate.bind(client);
			const originReady = Promise.withResolvers(), peerReady = Promise.withResolvers();
			const gates = [originReady, peerReady];
			client.duplicate = (...args) => {
				const sub = duplicate(...args);
				const subscribe = sub.subscribe.bind(sub);
				const gate = gates.shift();
				sub.subscribe = async (...channels) => { await gate.promise; return subscribe(...channels); };
				return sub;
			};
			const origin = make({ heartbeat: 40 }), peer = make({ heartbeat: 40 });
			origin.onRequest(serve(['local']));
			peer.onRequest(async () => {
				await new Promise(resolve => setTimeout(resolve, 100));
				return ['peer'];
			});
			const result = origin.broadcast('room', 'ping', null, { timeoutMs: 500 });
			await vi.advanceTimersByTimeAsync(60); // Even a periodic refresh must wait.
			expect.soft(await client.redis.zrange(key, 0, -1)).toEqual([]);
			peerReady.resolve();
			await vi.advanceTimersByTimeAsync(0);
			expect.soft(await client.redis.zrange(key, 0, -1)).toEqual([peer.instanceId]);
			originReady.resolve();
			await vi.advanceTimersByTimeAsync(150);
			expect(await result).toEqual(['local', 'peer']);
		});

		it('gives an unlisted peer a discovery window after delayed subscription', async () => {
			const peer = make();
			peer.onRequest(serve(['peer']));
			await vi.advanceTimersByTimeAsync(0);
			await client.redis.zrem(client.key('{topic-broadcast}:instances'), peer.instanceId);
			const gate = Promise.withResolvers();
			const duplicate = client.duplicate.bind(client);
			client.duplicate = (...args) => {
				const sub = duplicate(...args);
				const subscribe = sub.subscribe.bind(sub);
				sub.subscribe = async (...channels) => { await gate.promise; return subscribe(...channels); };
				return sub;
			};
			const origin = make();
			origin.onRequest(serve(['local']));
			const result = origin.broadcast('room', 'ping', null, { timeoutMs: 500 });
			await vi.advanceTimersByTimeAsync(100);
			gate.resolve();
			await vi.advanceTimersByTimeAsync(50);
			expect(await result).toEqual(['local', 'peer']);
		});

		it('deducts the subscription delay from the peer budget without re-encoding user data', async () => {
			const peer = make();
			peer.onRequest(async (topic, event, data, { timeoutMs }) => {
				await new Promise(resolve => setTimeout(resolve, timeoutMs));
				return [data, 'timeout'];
			});
			await vi.advanceTimersByTimeAsync(0);
			const duplicate = client.duplicate.bind(client);
			client.duplicate = (...args) => {
				const sub = duplicate(...args);
				const subscribe = sub.subscribe.bind(sub);
				sub.subscribe = async (...channels) => {
					await new Promise(resolve => setTimeout(resolve, 150));
					return subscribe(...channels);
				};
				return sub;
			};
			const toJSON = vi.fn(() => 'ok');
			const result = make().broadcast('room', 'ping', { toJSON }, { timeoutMs: 400 });
			await vi.advanceTimersByTimeAsync(400);
			expect(await result).toEqual(['ok', 'timeout']);
			expect(toJSON).toHaveBeenCalledOnce();
		});

		it('sends a notification once even if the origin is still subscribing at the deadline', async () => {
			const peer = make();
			const servePeer = vi.fn(async () => []);
			peer.onRequest(servePeer);
			await vi.advanceTimersByTimeAsync(0);
			const subscribe = Promise.withResolvers();
			const duplicate = client.duplicate.bind(client);
			client.duplicate = (...args) => {
				const sub = duplicate(...args);
				sub.subscribe = () => subscribe.promise;
				return sub;
			};
			const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 10 });
			try {
				const origin = make({ breaker });
				origin.onRequest(serve(['local']));
				await vi.advanceTimersByTimeAsync(0);
				breaker.failure(new Error('down'));
				await vi.advanceTimersByTimeAsync(10);
				const out = origin.broadcast('room', 'ping', null, { timeoutMs: 10 });
				expect(() => breaker.guard()).toThrow();
				await vi.advanceTimersByTimeAsync(11);
				expect(await out).toEqual(['local']);
				expect(servePeer).toHaveBeenCalledOnce();
				const release = breaker.guard();
				subscribe.resolve(1);
				await vi.advanceTimersByTimeAsync(0);
				expect(servePeer).toHaveBeenCalledOnce();
				release();
			} finally { breaker.destroy(); }
		});

		it('ignores a late publish acknowledgement after its probe expired', async () => {
			const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 30, probeTimeout: 80 });
			try {
				const ack = Promise.withResolvers();
				const publish = vi.spyOn(client.redis, 'publish').mockImplementationOnce(() => ack.promise);
				breaker.failure(new Error('down'));
				await vi.advanceTimersByTimeAsync(40);
				const result = make({ breaker }).broadcast('room', 'ping', null, { timeoutMs: 30 });
				await vi.advanceTimersByTimeAsync(140);
				expect(await result).toEqual([]);
				expect(publish).toHaveBeenCalledOnce();
				const release = breaker.guard();
				ack.resolve(1);
				await vi.advanceTimersByTimeAsync(0);
				expect(breaker.state).toBe('probing');
				expect(() => breaker.guard()).toThrow();
				release();
			} finally { breaker.destroy(); }
		});

		it('leaves a probe held by another operation untouched', async () => {
			const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 10 });
			try {
				breaker.failure(new Error('down'));
				await vi.advanceTimersByTimeAsync(10);
				const release = breaker.guard();
				const read = vi.spyOn(client.redis, 'eval'), send = vi.spyOn(client.redis, 'publish');
				const origin = make({ breaker });
				origin.onRequest(serve(['local']));
				const out = origin.broadcast('room', 'ping', null, { timeoutMs: 10 });
				await vi.advanceTimersByTimeAsync(10);
				expect(await out).toEqual(['local']);
				expect(read).not.toHaveBeenCalled();
				expect(send).not.toHaveBeenCalled();
				expect(breaker.state).toBe('probing');
				release();
			} finally { breaker.destroy(); }
		});
	});

	it('early-completes once every live instance answers (does not wait out the timeout)', async () => {
		const origin = make();
		const remote = make();
		origin.onRequest(serve([{ ok: true, reply: 'o' }]));
		remote.onRequest(serve([{ ok: true, reply: 'r' }]));
		await flush();

		// A 60s budget: if the collector waited the whole timeout this test would
		// hang far past vitest's default. Resolving fast proves presence-driven
		// early-completion.
		const start = Date.now();
		const out = await origin.broadcast('room', 'ping', null, { timeoutMs: 60000 });
		expect(Date.now() - start).toBeLessThan(2000);
		expect(out.length).toBe(2);
	});

	it('a remote instance with no subscribers contributes an empty set, never blocks', async () => {
		const origin = make();
		const remote = make();
		origin.onRequest(serve([{ ok: true, reply: 'o' }]));
		remote.onRequest(serve([])); // no local subscribers on the remote
		await flush();

		const out = await origin.broadcast('room', 'ping', null, { timeoutMs: 60000 });
		expect(out).toEqual([{ ok: true, reply: 'o' }]);
	});

	it('partial-success: a throwing remote handler contributes nothing but the broadcast still completes', async () => {
		const origin = make();
		const remote = make();
		origin.onRequest(serve([{ ok: true, reply: 'o' }]));
		remote.onRequest(async () => { throw new Error('serve boom'); });
		await flush();

		const out = await origin.broadcast('room', 'ping', null, { timeoutMs: 60000 });
		expect(out).toEqual([{ ok: true, reply: 'o' }]);
	});

	it('carries per-subscriber error outcomes through unchanged', async () => {
		const origin = make();
		const remote = make();
		origin.onRequest(serve([{ ok: false, error: 'timeout' }]));
		remote.onRequest(serve([{ ok: true, reply: 'ok' }]));
		await flush();

		const out = await origin.broadcast('room', 'ping', null, { timeoutMs: 60000 });
		expect(out).toContainEqual({ ok: false, error: 'timeout' });
		expect(out).toContainEqual({ ok: true, reply: 'ok' });
	});

	it('falls back to the timeout ceiling when a recorded instance never answers', async () => {
		const origin = make({ requestTimeoutMs: 5000 });
		origin.onRequest(serve([{ ok: true, reply: 'o' }]));
		await flush();

		// Plant a phantom instance in the presence set that has no live subscriber.
		const presenceKey = client.key('{topic-broadcast}:instances');
		await client.redis.zadd(presenceKey, Date.now(), 'phantom-instance');

		const start = Date.now();
		const out = await origin.broadcast('room', 'ping', null, { timeoutMs: 40 });
		const elapsed = Date.now() - start;
		expect(out).toEqual([{ ok: true, reply: 'o' }]); // only the local serve
		expect(elapsed).toBeGreaterThanOrEqual(30); // waited out the (short) ceiling
	});

	it('destroy removes this instance from the presence set', async () => {
		const origin = make();
		const other = make();
		origin.onRequest(serve([]));
		other.onRequest(serve([]));
		await flush();

		const presenceKey = client.key('{topic-broadcast}:instances');
		const before = await client.redis.zrange(presenceKey, 0, -1);
		expect(before).toContain(other.instanceId);

		await other.destroy();
		coordinators = coordinators.filter((c) => c !== other);
		const after = await client.redis.zrange(presenceKey, 0, -1);
		expect(after).not.toContain(other.instanceId);
	});

	it('does not wait for stale members and removes only those that crashed long ago', async () => {
		const presenceKey = client.key('{topic-broadcast}:instances');
		// A worker with a longer lifetime may still beat after a minute.
		await client.redis.zadd(presenceKey, Date.now() - 60_000, 'other-lifetime');
		await client.redis.zadd(presenceKey, Date.now() - 601_000, 'crashed');
		const origin = make({ presenceTtlMs: 100 });
		origin.onRequest(serve(['local']));
		await origin.ready();
		expect((await client.redis.zrange(presenceKey, 0, -1)).sort()).toEqual([origin.instanceId, 'other-lifetime'].sort());
		const started = performance.now();
		expect(await origin.broadcast('room', 'ping', null, { timeoutMs: 5000 })).toEqual(['local']);
		expect(performance.now() - started).toBeLessThan(2500);
	});

	it('exposes a stable instanceId per coordinator', () => {
		const a = make();
		const b = make();
		expect(typeof a.instanceId).toBe('string');
		expect(a.instanceId).not.toBe(b.instanceId);
	});
	describe('with a short heartbeat across a cached-clock step', () => {
		// Exact time and a cached now() that lags it, refreshing every 1010 ms;
		// heartbeats are captured and run on demand.
		let clock;
		beforeEach(() => { clock = installSteppedClock(); });
		afterEach(() => resetRuntimeEnv());
		const beat = async (h) => { h.cb(); await flush(); await flush(); };

		it('keeps a live peer in the presence set', async () => {
			const origin = make({ heartbeat: 300 });
			const peer = make({ heartbeat: 300 });
			origin.onRequest(serve([]));
			peer.onRequest(serve([]));
			await flush();
			const [originBeat, peerBeat] = clock.intervals;
			const presenceKey = client.key('{topic-broadcast}:instances');

			// The peer stamps 30 ms before the origin's beat, with the cached
			// clock refreshing at 1010 ms in between.
			clock.advance(990);
			await beat(peerBeat);
			clock.advance(30);
			await beat(originBeat);
			expect(await client.redis.zrange(presenceKey, 0, -1)).toContain(peer.instanceId);
		});

		it('removes a crashed peer once a lifetime of more than ten minutes is over', async () => {
			const origin = make({ heartbeat: 300_000 });
			const peer = make({ heartbeat: 300_000 });
			origin.onRequest(serve([]));
			peer.onRequest(serve([]));
			await flush();
			const [originBeat, peerBeat] = clock.intervals;
			const presenceKey = client.key('{topic-broadcast}:instances');
			await beat(peerBeat);

			// presenceTtlMs defaults to 900 s and the cutoff is inclusive.
			clock.advance(899_999);
			await beat(originBeat);
			expect(await client.redis.zrange(presenceKey, 0, -1)).toContain(peer.instanceId);
			clock.advance(1);
			await beat(originBeat);
			expect(await client.redis.zrange(presenceKey, 0, -1)).toEqual([origin.instanceId]);
		});
		it('does not wait on a peer whose last stamp is older than the TTL', async () => {
			const origin = make({ heartbeat: 300 });
			const peer = make({ heartbeat: 300 });
			origin.onRequest(serve([{ ok: true, reply: 'o' }]));
			peer.onRequest(serve([{ ok: true, reply: 'p' }]));
			await flush();
			const peerBeat = clock.intervals[1];
			const presenceKey = client.key('{topic-broadcast}:instances');
			// The silent peer's last stamp is 905 ms old at the broadcast, past
			// the default 900 ms TTL. The live peer's last beat came 10 ms
			// earlier, too soon to evict it, and the cached clock has not
			// stepped since before that stamp.
			clock.advance(100);
			await client.redis.zadd(presenceKey, clock.t, 'silent-peer');
			clock.advance(895);
			await beat(peerBeat);
			clock.advance(10);
			let settled = false;
			const out = origin.broadcast('room', 'ping', null, { timeoutMs: 60000 }).then((replies) => { settled = true; return replies; });
			for (let i = 0; i < 5; i++) await flush();
			expect(settled).toBe(true);
			expect(await out).toEqual([{ ok: true, reply: 'o' }, { ok: true, reply: 'p' }]);
		});
	});
	describe('when its subscriber cannot subscribe', () => {
		/** @type {Array<{ cb: () => void, ms: number, cleared: boolean, held: boolean }>} */
		let pauses;
		let opened, reachable, sink, subs;

		beforeEach(() => {
			pauses = [];
			opened = 0;
			subs = [];
			reachable = false;
			sink = captureRegistered();
			setRuntimeEnv({ timers: {
				set: (cb, ms) => {
					const timer = { cb, ms, cleared: false, held: true, unref() { timer.held = false; } };
					pauses.push(timer);
					return timer;
				},
				clear: (timer) => { if (timer) timer.cleared = true; }
			} });
			const duplicate = client.duplicate;
			client.duplicate = (...args) => {
				const sub = duplicate(...args);
				const subscribe = sub.subscribe.bind(sub);
				opened++;
				subs.push(sub);
				sub.subscribe = async (...channels) => {
					if (!reachable) throw new Error('Connection is closed.');
					return subscribe(...channels);
				};
				return sub;
			};
		});
		afterEach(() => { resetRuntimeEnv(); sink.stop(); });

		const waiting = () => pauses.filter((timer) => !timer.cleared);
		async function elapse() {
			const [timer] = waiting();
			timer.cleared = true;
			timer.cb();
			await flush();
		}

		it('a listening instance opens it again after growing pauses and answers without sending anything', async () => {
			const errors = [];
			const listener = make({ onError: (error) => errors.push(error.message) });
			listener.onRequest(serve(['answer']));
			await flush();
			for (let attempt = 0; attempt < 5; attempt++) {
				expect(opened).toBe(attempt + 1);
				expect(waiting()).toHaveLength(1);
				await elapse();
			}
			expect(pauses.map((timer) => timer.ms)).toEqual([1000, 2000, 4000, 5000, 5000, 5000]);
			expect(pauses.every((timer) => !timer.held)).toBe(true);
			expect(errors).toHaveLength(6);
			expect(sink.ids().filter((id) => id === EXTENSIONS_ERROR_IDS.TOPIC_BROADCAST_SUBSCRIBE)).toHaveLength(1);

			reachable = true;
			await elapse();
			expect(opened).toBe(7);
			expect(waiting()).toEqual([]);
			resetRuntimeEnv();
			const origin = make();
			expect(await origin.broadcast('room', 'ping')).toEqual(['answer']);
		});

		it('a broadcast that subscribes first ends the pause', async () => {
			const listener = make();
			listener.onRequest(serve(['answer']));
			await flush();
			reachable = true;
			const [pause] = waiting();
			const sent = listener.broadcast('room', 'ping', null, { timeoutMs: 60 });
			await flush();
			expect(pause.cleared).toBe(true);
			expect(opened).toBe(2);
			for (const timer of waiting()) timer.cb();
			expect(await sent).toEqual(['answer']);
		});

		it.each([
			['destroy()', (listener) => listener.destroy()],
			['a removed handler', (listener) => listener.onRequest(null)]
		])('%s ends the retries', async (_label, stop) => {
			const listener = make();
			listener.onRequest(serve([]));
			await flush();
			const [pause] = waiting();
			await stop(listener);
			await flush();
			expect(pause.cleared).toBe(true);
			pause.cb();
			await flush();
			expect(opened).toBe(1);
			expect(waiting()).toEqual([]);
		});

		it('an instance without a handler does not retry', async () => {
			const sender = make();
			const sent = sender.broadcast('room', 'ping', null, { timeoutMs: 40 });
			await flush();
			expect(opened).toBe(1);
			expect(pauses.map((timer) => timer.ms)).not.toContain(1000);
			for (const timer of waiting()) timer.cb();
			await sent;
		});

		it('a client that was shut down during the pause ends the retries', async () => {
			const listener = make();
			listener.onRequest(serve([]));
			await flush();
			client.redis.status = 'end';
			await elapse();
			// duplicate() of a bare ioredis client would open a new connection.
			expect(opened).toBe(1);
			expect(waiting()).toEqual([]);
		});

		it('a subscription that ends after it worked is opened again', async () => {
			reachable = true;
			const listener = make();
			listener.onRequest(serve(['answer']));
			await flush();
			subs[0]._listeners.get('end')();
			expect(waiting().map((timer) => timer.ms)).toEqual([1000]);
			await elapse();
			expect(opened).toBe(2);
			expect(waiting()).toEqual([]);
			resetRuntimeEnv();
			expect(await make().broadcast('room', 'ping')).toEqual(['answer']);
		});

		it('a client that refuses one connection does not end the retries', async () => {
			const errors = [];
			const listener = make({ onError: (error) => errors.push(error.message) });
			listener.onRequest(serve(['answer']));
			await flush();
			const { duplicate } = client;
			client.duplicate = () => { client.duplicate = duplicate; throw new Error('pool is busy'); };
			await elapse();
			expect(errors).toEqual(['Connection is closed.', 'pool is busy']);
			expect(waiting().map((timer) => timer.ms)).toEqual([2000]);
			reachable = true;
			await elapse();
			expect(waiting()).toEqual([]);
			resetRuntimeEnv();
			expect(await make().broadcast('room', 'ping')).toEqual(['answer']);
		});
	});
});
