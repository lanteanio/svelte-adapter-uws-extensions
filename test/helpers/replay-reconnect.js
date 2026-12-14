import { describe, expect, it, vi } from 'vitest';
import { WebSocket } from 'ws';
import { createTestServer } from 'svelte-adapter-uws/testing';
import { TEST_PLATFORM_CONTRACT } from 'svelte-adapter-uws/platform-contract';
import { connect, on } from 'svelte-adapter-uws/client';
import { createPubSubBus } from '../../src/redis/pubsub.js';
import { createShardedBus } from '../../src/redis/sharded-pubsub.js';
import { mockRedisClient } from './mock-redis.js';
import { mockPlatform } from './mock-platform.js';
import { subscribedWs } from './mock-ws.js';

const BUSES = { 'pub/sub bus': createPubSubBus, 'sharded bus': createShardedBus };
const WAIT = { timeout: 10000 };
const REPLAY = '__replay:';

/**
 * A client of the installed adapter loses its connection twice, with messages
 * published while it is away, against a real adapter server. Every message
 * must arrive or the client must be told to reload.
 *
 * `store(options)` opens a replay store on the backend under test; `redis` is
 * the client both buses use (a mock where the backend is not Redis). The
 * second instance has a store and a bus of its own, so nothing it observes
 * reaches the first one except through the backend and the bus.
 *
 * @param {() => { store: (options?: object) => any, redis?: any }} fixture
 */
export function replayReconnectCases(fixture) {
	describe.each(Object.keys(BUSES))('a client that reconnects through the %s', { timeout: 30000 }, (name) => {
		// An application that exports the bus hooks and nothing else, and one
		// that routes the ack through the wrapped platform itself.
		describe.each(['bus hooks only', 'wrapped topicEpoch'])('%s', (wiring) => {
			async function run({ topic = 'room', options, publisher = 'here', warm = false, replayOverride = null }, steps) {
				const { store, redis = mockRedisClient() } = fixture();
				const create = () => BUSES[name](redis, { platformContract: TEST_PLATFORM_CONTRACT });
				const bus = create(), peerBus = create();
				const replay = replayOverride ?? store(options);
				const peer = store(options);
				const frames = [];
				const seen = [];
				const here = { replay };
				let closes = 0;
				let helloSent = null;
				let client, release, server;
				try {
					vi.stubGlobal('WebSocket', class extends WebSocket {
						constructor(url) {
							super(url);
							this.on('message', (raw, binary) => { if (!binary) frames.push(JSON.parse(raw.toString())); });
						}
						send(data, ...rest) {
							if (!helloSent && typeof data === 'string' && data.includes('"hello"')) helloSent = data;
							return super.send(data, ...rest);
						}
					});
					const { open, subscribe, subscribeBatch, unsubscribe, close } = bus.hooks;
					server = await createTestServer({ handler: {
						open: wiring === 'bus hooks only' ? open : (ws, ctx) => {
							ctx.platform.topicEpoch = here.wrapped.topicEpoch;
							return open?.(ws, ctx);
						},
						...(subscribe ? { subscribe, subscribeBatch, unsubscribe } : {}),
						close(ws, ctx) { closes++; return close?.(ws, ctx); },
						...(typeof replay.resumeHook === 'function' ? { resume: replay.resumeHook() } : {})
					} });
					server.platform.replay = replay;
					here.wrapped = bus.wrap(server.platform);
					await bus.activate(server.platform);
					const peerPlatform = mockPlatform();
					await peerBus.activate(peerPlatform);
					const there = { replay: peer, wrapped: peerBus.wrap(peerPlatform) };
					const from = publisher === 'here' ? here : there;
					if (warm) await here.replay.publish(here.wrapped, topic, 'change', 'before');

					client = connect({ url: server.wsUrl });
					release = on(topic).subscribe(event => { if (event) seen.push(event.data); });
					const acks = () => frames.filter(m => m.type === 'subscribed' && m.topic === topic && m.ref !== undefined);
					await expect.poll(() => acks().length, WAIT).toBe(1);
					// Initial subscribe omits epoch on replay-backed platforms so clients
					// adopt the generation from the first live frame without reading storage.
					expect(acks()[0].epoch).toBeUndefined();
					expect(typeof server.platform.topicEpoch(topic)).not.toBe('object');
					await steps({
						topic, frames, seen, server, here, there, acks, get helloSent() { return helloSent; },
						stored: async n => expect(await from.replay.publish(from.wrapped, topic, 'change', n)).toMatchObject({ outcome: 'committed' }),
						async live(n) {
							await this.stored(n);
							await expect.poll(() => seen.at(-1), WAIT).toBe(n);
						},
						/** Run `work` with the client offline; resolves what the reconnect answered. */
						async away(work) {
							const closed = closes, acked = acks().length;
							client.simulateOffline();
							await expect.poll(() => closes, WAIT).toBe(closed + 1);
							await work();
							const before = frames.length;
							client.resumeOnline();
							await expect.poll(() => acks().length, WAIT).toBe(acked + 1);
							const answer = frames.slice(before).filter(m => m.topic === REPLAY + topic);
							const reconnectAck = acks()[acked];
							return {
								replayed: answer.filter(m => m.event === 'msg').map(m => m.data.data),
								reload: answer.some(m => m.event === 'rehydrate' || m.event === 'truncated' || m.data?.truncated === true),
								ackEpoch: reconnectAck?.epoch,
								rehydrateEpochs: answer.filter(m => m.event === 'rehydrate').map(m => m.data?.epoch)
							};
						}
					});
					// Never emit unsolicited ref-less subscribed frames on the wire.
					expect(frames.filter(m => m.type === 'subscribed' && m.ref === undefined)).toEqual([]);
					expect(typeof server.platform.topicEpoch(topic)).not.toBe('object');
				} finally {
					release?.();
					client?.close();
					await server?.close();
					await bus.deactivate();
					await peerBus.deactivate();
					replay.destroy?.();
					peer.destroy?.();
					vi.unstubAllGlobals();
				}
			}

			it.each(['here', 'peer'])('gets the messages of both gaps when the first publish comes from %s', async (publisher) => {
				await run({ publisher }, async (t) => {
					await t.live(1);
					await t.live(2);
					const storedEpoch = await t.there.replay.currentEpoch(t.topic);
					const first = await t.away(async () => { await t.stored(3); await t.stored(4); });
					expect({ replayed: first.replayed, reload: first.reload }).toEqual({ replayed: [3, 4], reload: false });
					expect(first.ackEpoch).toBe(storedEpoch);
					// Nothing is delivered between the two gaps.
					const second = await t.away(() => t.stored(5));
					expect(second.replayed).toContain(5);
					expect(second.ackEpoch).toBe(storedEpoch);
				});
			});

			it.each(['here', 'peer'])('is told to reload when the history published from %s was trimmed', async (publisher) => {
				await run({ publisher, options: { size: 1 } }, async (t) => {
					await t.live(1);
					await t.live(2);
					expect(await t.away(async () => { await t.stored(3); await t.stored(4); })).toMatchObject({ reload: true });
					await t.live(5);
					expect((await t.away(() => t.stored(6))).replayed).toEqual([6]);
				});
			});

			it('is told to reload after the topic restarted, and then follows the new numbering', async () => {
				await run({ publisher: 'peer' }, async (t) => {
					await t.live(1);
					await t.live(2);
					const first = await t.away(async () => {
						await t.there.replay.clearTopic(t.topic);
						await t.stored(3);
					});
					const nextEpoch = await t.there.replay.currentEpoch(t.topic);
					expect({ replayed: first.replayed, reload: first.reload }).toEqual({ replayed: [], reload: true });
					expect(first.rehydrateEpochs).toEqual([nextEpoch]);
					expect(first.ackEpoch).toBe(nextEpoch);
					await t.live(4);
					const second = await t.away(() => t.stored(5));
					expect({ replayed: second.replayed, reload: second.reload }).toEqual({ replayed: [5], reload: false });
					expect(second.ackEpoch).toBe(nextEpoch);
				});
			});

			it('follows a topic another instance restarted after this one had read it', async () => {
				await run({ publisher: 'peer', warm: true }, async (t) => {
					await t.there.replay.clearTopic(t.topic);
					await t.live(1);
					const gap = await t.away(() => t.stored(2));
					expect({ replayed: gap.replayed, reload: gap.reload }).toEqual({ replayed: [2], reload: false });
				});
			});

			it('is told to reload with a null epoch on every gap of a topic no store holds', async () => {
				await run({}, async (t) => {
					const publish = n => t.here.wrapped.publish(t.topic, 'change', n);
					for (const n of [1, 3, 5]) {
						publish(n);
						await expect.poll(() => t.seen.at(-1), WAIT).toBe(n);
						const gap = await t.away(() => { publish(n + 1); });
						expect({ replayed: gap.replayed, reload: gap.reload }).toEqual({ replayed: [], reload: true });
						expect(gap.rehydrateEpochs).toEqual([null]);
						expect(gap.ackEpoch).toBeUndefined();
					}
				});
			});

			it('acknowledges a later subscriber without unsolicited frames and lets it adopt the live generation', async () => {
				await run({ publisher: 'peer' }, async (t) => {
					await t.live(1);
					const ws = new WebSocket(t.server.wsUrl);
					try {
						const got = [];
						ws.on('message', (raw, binary) => { if (!binary) got.push(JSON.parse(raw.toString())); });
						await new Promise((resolve, reject) => { ws.once('open', resolve); ws.once('error', reject); });
						if (t.helloSent) {
							ws.send(t.helloSent);
							await expect.poll(() => got.some(m => m.type === 'hello-ok'), WAIT).toBe(true);
						}
						ws.send(JSON.stringify({ type: 'subscribe', topic: t.topic, ref: 7 }));
						await expect.poll(() => got.some(m => m.type === 'subscribed' && m.ref === 7), WAIT).toBe(true);
						expect(got.find(m => m.ref === 7)?.epoch).toBeUndefined();
						await t.live(2);
						await expect.poll(() => got.some(m => m.seq === 2), WAIT).toBe(true);
						expect(got.find(m => m.seq === 2)?.epoch).toBe(await t.there.replay.currentEpoch(t.topic));
						expect(got.filter(m => m.type === 'subscribed')).toHaveLength(1);
					} finally { ws.terminate(); }
				});
			});

			it('acknowledges subscriptions and delivers live events while the replay store is down or silent', async () => {
				const currentEpoch = vi.fn(() => new Promise(() => {}));
				const failingReplay = {
					currentEpoch,
					cachedEpoch: () => 0
				};
				await run({ replayOverride: failingReplay }, async (t) => {
					expect(currentEpoch).not.toHaveBeenCalled();
					expect(t.frames.filter(m => m.type === 'subscribe-denied')).toEqual([]);
					t.here.wrapped.publish(t.topic, 'change', 'live-during-outage');
					await expect.poll(() => t.seen.at(-1), WAIT).toBe('live-during-outage');
				});
			});
		});
	});
}

/**
 * Backend-level generation, vacant-offset truncation, and standalone replay
 * checks shared by Redis sorted-set, Redis stream, and PostgreSQL stores.
 *
 * @param {() => { store: (options?: object) => any }} fixture
 */
export function replayEdgeCases(fixture) {
	describe('standalone replay and vacant/absent resume checks', { timeout: 30000 }, () => {
		it('recovers gaps on a standalone server without a bus when topicEpoch returns undefined', async () => {
			const { store } = fixture();
			const replay = store({ size: 10 });
			const topic = 'standalone-room';
			const frames = [];
			const seen = [];
			let closes = 0;
			let server, client, release;
			try {
				vi.stubGlobal('WebSocket', class extends WebSocket {
					constructor(url) {
						super(url);
						this.on('message', (raw, binary) => { if (!binary) frames.push(JSON.parse(raw.toString())); });
					}
				});
				server = await createTestServer({ handler: {
					resume: replay.resumeHook(),
					close() { closes++; }
				} });
				server.platform.topicEpoch = () => undefined;

				client = connect({ url: server.wsUrl });
				release = on(topic).subscribe(event => { if (event) seen.push(event.data); });
				const acks = () => frames.filter(m => m.type === 'subscribed' && m.topic === topic && m.ref !== undefined);
				await expect.poll(() => acks().length, WAIT).toBe(1);
				expect(acks()[0].epoch).toBeUndefined();

				await replay.publish(server.platform, topic, 'change', 1);
				await replay.publish(server.platform, topic, 'change', 2);
				await expect.poll(() => seen.at(-1), WAIT).toBe(2);
				const epoch = await replay.currentEpoch(topic);

				client.simulateOffline();
				await expect.poll(() => closes, WAIT).toBe(1);
				await replay.publish(server.platform, topic, 'change', 3);
				await replay.publish(server.platform, topic, 'change', 4);
				const before = frames.length;
				client.resumeOnline();
				await expect.poll(() => acks().length, WAIT).toBe(2);
				const answer = frames.slice(before).filter(m => m.topic === REPLAY + topic);
				expect(answer.filter(m => m.event === 'msg').map(m => m.data.data)).toEqual([3, 4]);
				expect(acks()[1].epoch).toBe(epoch);

				// Second disconnect with zero live frames between gaps.
				client.simulateOffline();
				await expect.poll(() => closes, WAIT).toBe(2);
				await replay.publish(server.platform, topic, 'change', 5);
				const before2 = frames.length;
				client.resumeOnline();
				await expect.poll(() => acks().length, WAIT).toBe(3);
				const answer2 = frames.slice(before2).filter(m => m.topic === REPLAY + topic);
				expect(answer2.filter(m => m.event === 'msg').map(m => m.data.data)).toContain(5);
				expect(answer2.some(m => m.event === 'rehydrate' || m.event === 'truncated' || m.data?.truncated === true)).toBe(false);
				expect(acks()[2].epoch).toBe(epoch);
				expect(frames.filter(m => m.type === 'subscribed' && m.ref === undefined)).toEqual([]);
			} finally {
				release?.();
				client?.close();
				await server?.close();
				replay.destroy?.();
				vi.unstubAllGlobals();
			}
		});

		it('truncates a nonzero offset against a matching vacant or cleared generation and above the counter', async () => {
			const { store } = fixture();
			const replay = store({ size: 10 });
			const platform = mockPlatform();
			try {
				// 1. Vacant generation created by currentEpoch() at seq 0.
				const vacantTopic = 'vacant-offset';
				const vacantEpoch = await replay.currentEpoch(vacantTopic);
				expect(vacantEpoch).toBeGreaterThan(0);

				platform.reset();
				const wm1 = await replay.replay(subscribedWs(vacantTopic), vacantTopic, 5, platform, 'req-v', vacantEpoch);
				expect(wm1).toBeUndefined();
				expect(platform.sent.map(({ event, data }) => ({ event, data }))).toEqual([
					{ event: 'truncated', data: null },
					{ event: 'end', data: { reqId: 'req-v', truncated: true } }
				]);

				// Same through resumeHook().
				platform.reset();
				const hook = replay.resumeHook();
				const covered1 = await hook(subscribedWs(vacantTopic), {
					lastSeenSeqs: { [vacantTopic]: 5 },
					lastSeenEpochs: { [vacantTopic]: vacantEpoch },
					platform,
					reqId: 'res-v'
				});
				expect(covered1).toEqual({});
				expect(platform.sent.map(({ event, data }) => ({ event, data }))).toEqual([
					{ event: 'truncated', data: null },
					{ event: 'end', data: { reqId: 'res-v', truncated: true } }
				]);

				// 2. Cleared generation at seq 0 with matching new epoch.
				const clearedTopic = 'cleared-offset';
				await replay.publish(platform, clearedTopic, 'change', 1);
				await replay.clearTopic(clearedTopic);
				const clearedEpoch = await replay.currentEpoch(clearedTopic);
				platform.reset();
				const wm2 = await replay.replay(subscribedWs(clearedTopic), clearedTopic, 3, platform, 'req-c', clearedEpoch);
				expect(wm2).toBeUndefined();
				expect(platform.sent.map(({ event, data }) => ({ event, data }))).toEqual([
					{ event: 'truncated', data: null },
					{ event: 'end', data: { reqId: 'req-c', truncated: true } }
				]);

				// 3. Active topic where presented sinceSeq exceeds the stored counter.
				const activeTopic = 'ahead-offset';
				await replay.publish(platform, activeTopic, 'change', 1);
				await replay.publish(platform, activeTopic, 'change', 2);
				const activeEpoch = await replay.currentEpoch(activeTopic);
				platform.reset();
				const wm3 = await replay.replay(subscribedWs(activeTopic), activeTopic, 5, platform, 'req-a', activeEpoch);
				expect(wm3).toBeUndefined();
				expect(platform.sent.map(({ event, data }) => ({ event, data }))).toEqual([
					{ event: 'truncated', data: null },
					{ event: 'end', data: { reqId: 'req-a', truncated: true } }
				]);

				// Position 0 on a vacant generation is still caught up (not truncated).
				platform.reset();
				const wm0 = await replay.replay(subscribedWs(vacantTopic), vacantTopic, 0, platform, 'req-0', vacantEpoch);
				expect(wm0).toBe(0);
				expect(platform.sent.map(({ event, data }) => ({ event, data }))).toEqual([
					{ event: 'end', data: { reqId: 'req-0' } }
				]);
			} finally {
				replay.destroy?.();
			}
		});

		it('emits rehydrate with epoch null for absent topics, including hostile epoch -1', async () => {
			const { store } = fixture();
			const replay = store({ size: 10 });
			const platform = mockPlatform();
			try {
				const hook = replay.resumeHook();
				const covered = await hook(subscribedWs('ghost-a'), {
					lastSeenSeqs: { 'ghost-a': 3, 'ghost-b': 4 },
					lastSeenEpochs: { 'ghost-a': -1, 'ghost-b': 999 },
					platform
				});
				expect(covered).toEqual({});
				expect(platform.sent.map(({ topic, event, data }) => ({ topic, event, data }))).toEqual([
					{ topic: '__replay:ghost-a', event: 'rehydrate', data: { epoch: null } },
					{ topic: '__replay:ghost-b', event: 'rehydrate', data: { epoch: null } }
				]);
				// Ack after absent resume omits epoch (undefined, never -1).
				expect(platform.topicEpoch('ghost-a')).toBeUndefined();
				expect(platform.topicEpoch('ghost-b')).toBeUndefined();
			} finally {
				replay.destroy?.();
			}
		});
	});
}
