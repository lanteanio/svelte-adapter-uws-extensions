import { once } from 'node:events';
import { describe, expect, it, vi } from 'vitest';
import { WebSocket } from 'ws';
import { createTestServer } from 'svelte-adapter-uws/testing';
import { TEST_PLATFORM_CONTRACT } from 'svelte-adapter-uws/platform-contract';
import { connect, on } from 'svelte-adapter-uws/client';
import { createPubSubBus } from '../../../src/redis/pubsub.js';
import { createShardedBus } from '../../../src/redis/sharded-pubsub.js';
import { createCircuitBreaker } from '../../../src/shared/breaker.js';
import { mockRedisClient } from '../../helpers/mock-redis.js';
import { mockPlatform } from '../../helpers/mock-platform.js';
import { subscribedWs } from '../../helpers/mock-ws.js';
import { nativeTestServer, shardedPubsub } from './capabilities.js';

const WAIT = { timeout: 10000 };
const REPLAY = '__replay:';

/**
 * Real-backend reconnect, outage, non-replay rehydrate, and vacant-offset
 * integration cases shared across Redis (sorted-set and stream) and Postgres.
 *
 * `fixture()` returns:
 * - `replay`: store instance bound to the test backend
 * - `peer`: independent store instance on the same backend (no shared cache)
 * - `redis` (optional): real Redis client for real bus relay; defaults to an
 *   in-memory Redis client when testing Postgres replay
 * - `createWithBreaker` (optional): factory `(breaker) => store` for testing
 *   subscriptions while the replay store circuit breaker is open
 *
 * @param {() => { replay: any, peer: any, redis?: any, postgres?: any, createWithBreaker?: (breaker: any) => any }} fixture
 */
export function replayReconnectIntegrationCases(fixture) {
	const busNames = shardedPubsub ? ['pub/sub', 'sharded'] : ['pub/sub'];

	it.runIf(nativeTestServer).each(['unsubscribe', 'close'])('withholds history after %s during a backend read', async action => {
		const { replay, peer, redis, postgres } = fixture();
		const topic = 'int-read';
		const opened = Promise.withResolvers();
		const server = await createTestServer({ handler: {
			open(ws, { platform }) {
				platform.subscribe(ws, topic);
				opened.resolve(ws);
			}
		} });
		let socket, read, send;
		try {
			await expect(replay.publish(server.platform, topic, 'change', 1)).resolves.toMatchObject({ outcome: 'committed' });
			socket = new WebSocket(server.wsUrl);
			const frames = [];
			socket.on('message', (raw, binary) => {
				if (!binary) frames.push(JSON.parse(raw.toString()));
			});
			await once(socket, 'open');
			const ws = await opened.promise;
			// End membership after the driver accepts the read, before its reply.
			const driver = redis?.redis ?? postgres;
			const method = redis ? 'sendCommand' : 'query';
			const dispatch = driver[method].bind(driver);
			read = vi.spyOn(driver, method).mockImplementationOnce((...args) => {
				const reply = dispatch(...args);
				if (action === 'close') ws.end();
				else server.platform.unsubscribe(ws, topic);
				return reply;
			});
			send = vi.spyOn(server.platform, 'send');
			await replay.replay(ws, topic, 0, server.platform, 'history');
			expect(read).toHaveBeenCalled();
			expect(send).toHaveBeenCalledExactlyOnceWith(ws, REPLAY + topic, 'denied', { code: 'FORBIDDEN', reqId: 'history' });
			if (socket.readyState !== WebSocket.CLOSED) {
				const closed = once(socket, 'close');
				socket.close();
				await closed;
			}
			expect(frames.filter(frame => frame.topic === REPLAY + topic).map(frame => frame.event))
				.toEqual(action === 'close' ? [] : ['denied']);
		} finally {
			send?.mockRestore();
			read?.mockRestore();
			socket?.terminate();
			await server.close();
			peer.destroy?.();
		}
	});

	// platform.publish() numbers its messages apart from the buffer: the last of
	// two takes the number of a stored message, the last of twenty is ahead of all.
	it.runIf(nativeTestServer).each([[0, [3, 4, 5], undefined], [2, [3, 4, 5], true], [20, [], true]])('answers a client whose last %i messages came from platform.publish()', async (count, expected, truncated) => {
		const { replay, peer } = fixture();
		const topic = 'int-typing-' + count;
		const server = await createTestServer({ handler: {
			message(ws, { data, msg, platform }) {
				const frame = msg ?? JSON.parse(Buffer.from(data).toString());
				if (frame.type === 'replay') return replay.replay(ws, frame.topic, frame.since, platform, frame.reqId, frame.epoch, frame.event);
			}
		} });
		const sockets = [];
		async function dial() {
			const socket = new WebSocket(server.wsUrl), frames = [];
			sockets.push(socket);
			socket.on('message', (raw, binary) => { if (!binary) frames.push(JSON.parse(raw.toString())); });
			await once(socket, 'open');
			socket.send(JSON.stringify({ type: 'subscribe', topic, ref: 1 }));
			await expect.poll(() => frames.some(frame => frame.type === 'subscribed'), WAIT).toBe(true);
			return { socket, frames };
		}
		try {
			const before = await dial();
			for (const n of [1, 2]) await replay.publish(server.platform, topic, 'said', n);
			const { epoch } = await replay.read(topic, 0);
			for (let i = 0; i < count; i++) server.platform.publish(topic, 'typing', {});
			const live = () => before.frames.filter(frame => frame.topic === topic && frame.event);
			await expect.poll(() => live().length, WAIT).toBe(2 + count);
			const last = live().at(-1);
			before.socket.terminate();
			for (const n of [3, 4, 5]) await replay.publish(server.platform, topic, 'said', n);
			const after = await dial();
			after.socket.send(JSON.stringify({ type: 'replay', topic, since: last.seq, reqId: 'r', epoch, event: last.event }));
			const answer = () => after.frames.filter(frame => frame.topic === REPLAY + topic);
			await expect.poll(() => answer().at(-1)?.event, WAIT).toBe('end');
			expect(answer().at(-1).data.truncated).toBe(truncated);
			expect(answer().filter(frame => frame.event === 'msg').map(frame => frame.data.data)).toEqual(expected);
		} finally {
			for (const socket of sockets) socket.terminate();
			await server.close();
			peer.destroy?.();
		}
	});

	describe.runIf(nativeTestServer).each(busNames)('real-client reconnect (%s bus)', { timeout: 30000 }, (busName) => {
		const createBus = busName === 'sharded' ? createShardedBus : createPubSubBus;

		async function openRig(topic, replayOverride = null) {
			const fx = fixture();
			const redis = fx.redis ?? mockRedisClient();
			const bus = createBus(redis, { platformContract: TEST_PLATFORM_CONTRACT });
			const peerBus = createBus(redis, { platformContract: TEST_PLATFORM_CONTRACT });
			const replay = replayOverride ?? fx.replay;
			const peer = fx.peer;
			const frames = [];
			const seen = [];
			let closes = 0;
			let server, client, release;

			vi.stubGlobal('WebSocket', class extends WebSocket {
				constructor(url) {
					super(url);
					this.on('message', (raw, binary) => { if (!binary) frames.push(JSON.parse(raw.toString())); });
				}
			});
			const { open, subscribe, subscribeBatch, unsubscribe, close } = bus.hooks;
			server = await createTestServer({ handler: {
				...(open ? { open } : {}),
				...(subscribe ? { subscribe, subscribeBatch, unsubscribe } : {}),
				close(ws, ctx) { closes++; return close?.(ws, ctx); },
				...(typeof replay.resumeHook === 'function' ? { resume: replay.resumeHook() } : {})
			} });
			server.platform.replay = replay;
			const wrapped = bus.wrap(server.platform);
			await bus.activate(server.platform);
			const peerPlatform = mockPlatform();
			await peerBus.activate(peerPlatform);
			const peerWrapped = peerBus.wrap(peerPlatform);

			client = connect({ url: server.wsUrl });
			release = on(topic).subscribe(event => { if (event) seen.push(event.data); });
			const acks = () => frames.filter(m => m.type === 'subscribed' && m.topic === topic && m.ref !== undefined);
			await expect.poll(() => acks().length, WAIT).toBe(1);
			expect(acks()[0].epoch).toBeUndefined();

			return {
				fx, replay, peer, wrapped, peerWrapped, frames, seen, server, acks,
				async away(work) {
					const closed = closes, acked = acks().length;
					client.simulateOffline();
					await expect.poll(() => closes, WAIT).toBe(closed + 1);
					await work();
					const before = frames.length;
					client.resumeOnline();
					await expect.poll(() => acks().length, WAIT).toBe(acked + 1);
					const answer = frames.slice(before).filter(m => m.topic === REPLAY + topic);
					return {
						replayed: answer.filter(m => m.event === 'msg').map(m => m.data.data),
						reload: answer.some(m => m.event === 'rehydrate' || m.event === 'truncated' || m.data?.truncated === true),
						rehydrateEpochs: answer.filter(m => m.event === 'rehydrate').map(m => m.data?.epoch),
						ackEpoch: acks()[acked]?.epoch
					};
				},
				async cleanup() {
					release?.();
					client?.close();
					await server?.close();
					await bus.deactivate();
					await peerBus.deactivate();
					peer.destroy?.();
					if (replayOverride) replayOverride.destroy?.();
					vi.unstubAllGlobals();
				}
			};
		}

		it('recovers cold-subscribe gaps when a peer publishes and across clearTopic rotation', async () => {
			const topic = 'int-cold-gap-' + busName;
			const rig = await openRig(topic);
			try {
				expect(rig.replay.cachedEpoch(topic)).toBe(0);
				await rig.peer.publish(rig.peerWrapped, topic, 'change', 1);
				await rig.peer.publish(rig.peerWrapped, topic, 'change', 2);
				await expect.poll(() => rig.seen.at(-1), WAIT).toBe(2);
				const epoch = await rig.peer.currentEpoch(topic);
				expect(epoch).toBeGreaterThan(0);

				const first = await rig.away(async () => {
					await rig.peer.publish(rig.peerWrapped, topic, 'change', 3);
					await rig.peer.publish(rig.peerWrapped, topic, 'change', 4);
				});
				expect({ replayed: first.replayed, reload: first.reload }).toEqual({ replayed: [3, 4], reload: false });
				expect(first.ackEpoch).toBe(epoch);

				const second = await rig.away(async () => {
					await rig.peer.publish(rig.peerWrapped, topic, 'change', 5);
				});
				expect(second.replayed).toContain(5);
				expect(second.ackEpoch).toBe(epoch);

				const rotated = await rig.away(async () => {
					await rig.peer.clearTopic(topic);
					await rig.peer.publish(rig.peerWrapped, topic, 'change', 6);
				});
				const nextEpoch = await rig.peer.currentEpoch(topic);
				expect(nextEpoch).not.toBe(epoch);
				expect({ replayed: rotated.replayed, reload: rotated.reload }).toEqual({ replayed: [], reload: true });
				expect(rotated.rehydrateEpochs).toEqual([nextEpoch]);
				expect(rotated.ackEpoch).toBe(nextEpoch);
				expect(rig.frames.filter(m => m.type === 'subscribed' && m.ref === undefined)).toEqual([]);
			} finally {
				await rig.cleanup();
			}
		});

		it('acknowledges subscriptions and delivers live events while the replay breaker is open', async () => {
			const fx = fixture();
			fx.peer.destroy?.();
			if (!fx.createWithBreaker) return;
			const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 60_000 });
			breaker.failure(new Error('store unreachable'));
			const brokenReplay = fx.createWithBreaker(breaker);
			const topic = 'int-outage-' + busName;
			const rig = await openRig(topic, brokenReplay);
			try {
				expect(rig.frames.filter(m => m.type === 'subscribe-denied')).toEqual([]);
				rig.wrapped.publish(topic, 'change', 'still-live');
				await expect.poll(() => rig.seen.at(-1), WAIT).toBe('still-live');
			} finally {
				await rig.cleanup();
				breaker.destroy();
			}
		});

		it('rehydrates non-replay topics with epoch null on every gap', async () => {
			const topic = 'int-non-replay-' + busName;
			const rig = await openRig(topic);
			try {
				for (const n of [1, 3]) {
					rig.wrapped.publish(topic, 'change', n);
					await expect.poll(() => rig.seen.at(-1), WAIT).toBe(n);
					const gap = await rig.away(() => { rig.wrapped.publish(topic, 'change', n + 1); });
					expect({ replayed: gap.replayed, reload: gap.reload }).toEqual({ replayed: [], reload: true });
					expect(gap.rehydrateEpochs).toEqual([null]);
					expect(gap.ackEpoch).toBeUndefined();
				}
			} finally {
				await rig.cleanup();
			}
		});
	});

	it('truncates a nonzero offset against a real vacant generation', async () => {
		const { replay, peer } = fixture();
		const platform = mockPlatform();
		const topic = 'int-vacant-offset';
		try {
			const vacant = await replay.currentEpoch(topic);
			expect(vacant).toBeGreaterThan(0);
			const wm = await replay.replay(subscribedWs(topic), topic, 4, platform, 'vac-1', vacant);
			expect(wm).toBeUndefined();
			expect(platform.sent.map(({ event, data }) => ({ event, data }))).toEqual([
				{ event: 'truncated', data: null },
				{ event: 'end', data: { reqId: 'vac-1', truncated: true } }
			]);
		} finally {
			peer.destroy?.();
		}
	});
}
