// A client `replay` frame names its topic, so the replay gate must answer
// "may this connection read what it holds?" and not "may it be granted this?".
// Driven through the REAL adapter message loop (svelte-adapter-uws/testing):
// a real uWebSockets.js server, a real WS client, the README's message-hook
// wiring, and each replay store's own resume hook. History is published
// before the client connects, so every `msg` frame the client sees came out
// of the buffer.
import { describe, it, expect, afterEach, vi } from 'vitest';
import { createTestServer } from 'svelte-adapter-uws/testing';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { mockWs, subscribedWs } from '../helpers/mock-ws.js';
import { mockPlatform } from '../helpers/mock-platform.js';
import { mockPgClient } from '../helpers/mock-pg.js';
import { interceptReplayRead } from '../helpers/replay-generations.js';
import { createReplay as createRedisReplay } from '../../src/redis/replay.js';
import { createReplay as createPgReplay } from '../../src/postgres/replay.js';
import { registerPluginOwnedPrefix, markSideEffectHooks, pendingSubscribe, trackedSubscribe, trackedUnsubscribe } from 'svelte-adapter-uws/subscriptions';

let uWS;
try {
	uWS = (await import('svelte-adapter-uws/internal/native')).default;
} catch {
	uWS = null;
}
const describeUWS = uWS ? describe : describe.skip;

const SECRET = 'tenant-b:orders';
const GRANTED = 'tenant-a:orders';

/** @type {Array<() => Promise<void> | void>} */
const cleanups = [];

afterEach(async () => {
	for (const fn of cleanups.splice(0).reverse()) {
		try { await fn(); } catch { /* already closed */ }
	}
});

const STORES = [
	{ name: 'redis sorted-set', make: () => createRedisReplay(mockRedisClient('rgg:'), { size: 100 }) },
	{ name: 'redis stream', make: () => createRedisReplay(mockRedisClient('rgg:'), { size: 100, storage: 'stream' }) },
	{ name: 'postgres', make: () => createPgReplay(mockPgClient(), { size: 100, cleanupInterval: 0 }) }
];

// A plugin-owned namespace whose subscribe hook admits the topic itself, as
// the groups plugin does for `__group:`. The adapter lets a recover-on-subscribe
// for it through the armed gate while that hook settles.
const OWNED = '__rgg-owned:';
registerPluginOwnedPrefix(OWNED);
const ownedHooks = markSideEffectHooks({
	async subscribe(ws, topic) {
		if (!topic.startsWith(OWNED)) return undefined;
		await new Promise((resolve) => setTimeout(resolve, 5));
		trackedSubscribe(ws, topic);
		return undefined;
	}
}, ['subscribe']);

async function connect(url) {
	const { WebSocket } = await import('ws');
	const ws = new WebSocket(url);
	const frames = [];
	const waiters = [];
	ws.on('message', (raw, isBinary) => {
		if (isBinary) return;
		let m;
		try { m = JSON.parse(raw.toString()); } catch { return; }
		frames.push(m);
		for (const w of waiters.slice()) {
			if (w.pred(m)) { waiters.splice(waiters.indexOf(w), 1); w.resolve(m); }
		}
	});
	await new Promise((resolve, reject) => {
		ws.once('open', resolve);
		ws.once('error', reject);
	});
	cleanups.push(() => ws.close());
	return {
		frames,
		send: (frame) => ws.send(JSON.stringify(frame)),
		waitFor(pred, timeoutMs = 3000) {
			const hit = frames.find(pred);
			if (hit) return Promise.resolve(hit);
			return new Promise((resolve, reject) => {
				const w = { pred, resolve };
				waiters.push(w);
				setTimeout(() => {
					const i = waiters.indexOf(w);
					if (i >= 0) { waiters.splice(i, 1); reject(new Error('waitFor timeout')); }
				}, timeoutMs);
			});
		}
	};
}

const replayFrames = (frames, topic) => frames.filter((f) => f.topic === '__replay:' + topic);
const msgs = (frames, topic) => replayFrames(frames, topic).filter((f) => f.event === 'msg');
const settled = (topic, reqId) => (f) =>
	f.topic === '__replay:' + topic && (f.event === 'end' || f.event === 'denied') && f.data?.reqId === reqId;

/**
 * @param {any} store
 * @param {{ authorizeWireSubscribe?: boolean | 'strict', subscribe?: Function, allowNonAsciiTopics?: boolean }} posture
 * @param {{ topics?: string[], grants?: string[] }} [extra] - further topics to
 *   give three buffered events, and further topics to grant on open
 */
async function start(store, posture, { topics = [], grants = [] } = {}) {
	const handler = {
		// The connection is granted GRANTED (and `grants`) server-side and nothing else.
		open(ws, { platform }) {
			for (const topic of [GRANTED, ...grants]) platform.subscribe(ws, topic);
		},
		async message(ws, { data, platform }) {
			const msg = JSON.parse(Buffer.from(data).toString());
			if (msg.type === 'replay') {
				await store.replay(ws, msg.topic, msg.since, platform, msg.reqId);
			}
		},
		resume: store.resumeHook()
	};
	if (posture.subscribe) handler.subscribe = posture.subscribe;
	const server = await createTestServer({
		handler,
		authorizeWireSubscribe: posture.authorizeWireSubscribe,
		allowNonAsciiTopics: posture.allowNonAsciiTopics
	});
	cleanups.push(() => server.close());
	cleanups.push(() => store.destroy?.());
	for (const topic of [SECRET, GRANTED, ...topics]) {
		for (let i = 1; i <= 3; i++) await store.publish(server.platform, topic, 'created', { order: i, topic });
	}
	return server;
}

const ARMED = [
	{ name: 'legacy gate, no app hook', posture: { authorizeWireSubscribe: true } },
	{ name: 'strict gate, no app hook', posture: { authorizeWireSubscribe: 'strict' } },
	{ name: 'strict gate, permissive app hook', posture: { authorizeWireSubscribe: 'strict', subscribe: () => true } }
];

describe.each(STORES)('direct replay admission on $name', ({ make }) => {
	it.each(['room', OWNED + 'room'])('waits for the pending grant of %s', async (topic) => {
		const store = make(), platform = mockPlatform(), ws = mockWs();
		try {
			const gate = Promise.withResolvers();
			const subscribing = pendingSubscribe(ws, topic, async (lane) => {
				await gate.promise;
				return lane.install();
			});
			const reading = store.replay(ws, topic, 0, platform, 'req');
			await new Promise(resolve => setImmediate(resolve));
			expect(platform.sent).toEqual([]);
			gate.resolve();
			await subscribing;
			await reading;
			expect(platform.sent.at(-1)).toMatchObject({ event: 'end', data: { reqId: 'req' } });
		} finally { store.destroy?.(); }
	});

	it('rejects membership removed during authorization and releases the pending slot', async () => {
		const store = make(), platform = mockPlatform(), ws = subscribedWs('room');
		const entered = Promise.withResolvers(), gate = Promise.withResolvers();
		platform.checkSubscribe = async () => { entered.resolve(); await gate.promise; return null; };
		try {
			const reading = store.replay(ws, 'room', 0, platform, 'first');
			await entered.promise;
			trackedUnsubscribe(ws, 'room');
			gate.resolve();
			await reading;
			expect(platform.sent).toHaveLength(1);
			expect(platform.sent[0]).toMatchObject({ event: 'denied', data: { code: 'FORBIDDEN', reqId: 'first' } });
			trackedSubscribe(ws, 'room');
			await store.replay(ws, 'room', 0, platform, 'second');
			expect(platform.sent.at(-1)).toMatchObject({ event: 'end', data: { reqId: 'second' } });
		} finally { gate.resolve(); store.destroy?.(); }
	});

	it('holds 64 concurrent requests per socket and omits overlong request ids', async () => {
		const store = make(), platform = mockPlatform(), ws = subscribedWs('room');
		const gate = Promise.withResolvers();
		platform.checkSubscribe = () => gate.promise;
		const pending = Array.from({ length: 64 }, (_, i) => store.replay(ws, 'room', 0, platform, i));
		try {
			await store.replay(ws, 'room', 0, platform, 'x'.repeat(257));
			expect(platform.sent).toHaveLength(1);
			expect(platform.sent[0].data).toEqual({ code: 'RATE_LIMITED' });
		} finally {
			gate.resolve(null);
			await Promise.all(pending);
			store.destroy?.();
		}
		expect(platform.sent.filter(frame => frame.event === 'end')).toHaveLength(64);
	});
});

// Park the store's history read so the membership can end while it is in flight.
function holdPgRead(client, around) {
	const original = client.query.bind(client);
	client.query = (statement, ...args) => {
		if (!statement?.text?.includes('SELECT c.current_seq')) return original(statement, ...args);
		client.query = original;
		return around(() => original(statement, ...args));
	};
}

const HELD_READS = [
	{ name: 'redis sorted-set', client: () => mockRedisClient('rgh:'), store: (c) => createRedisReplay(c, { size: 100 }), hold: interceptReplayRead },
	{ name: 'redis stream', client: () => mockRedisClient('rgh:'), store: (c) => createRedisReplay(c, { size: 100, storage: 'stream' }), hold: interceptReplayRead },
	{ name: 'postgres', client: () => mockPgClient(), store: (c) => createPgReplay(c, { size: 100, cleanupInterval: 0 }), hold: holdPgRead }
];

describe.each(HELD_READS)('direct replay on $name', ({ client: makeClient, store: makeStore, hold }) => {
	it.each(['unsubscribe', 'unsubscribe and resubscribe', 'close'])('delivers no history after %s mid-read', async (action) => {
		const client = makeClient(), store = makeStore(client), platform = mockPlatform(), ws = subscribedWs('room');
		try {
			await store.publish(platform, 'room', 'change', 1);
			await store.publish(platform, 'room', 'change', 2);
			const entered = Promise.withResolvers(), release = Promise.withResolvers();
			hold(client, async (execute) => {
				entered.resolve();
				await release.promise;
				return execute();
			});
			const reading = store.replay(ws, 'room', 0, platform, 'req');
			await entered.promise;
			const send = vi.spyOn(platform, 'send');
			if (action === 'close') ws.close();
			else {
				trackedUnsubscribe(ws, 'room');
				if (action === 'unsubscribe and resubscribe') trackedSubscribe(ws, 'room');
			}
			release.resolve();
			await reading;
			// Check attempts too. The mock silently drops every send to a closed socket.
			expect(send).toHaveBeenCalledExactlyOnceWith(ws, '__replay:room', 'denied', { code: 'FORBIDDEN', reqId: 'req' });
			if (action === 'close') expect(platform.sent).toEqual([]);
		} finally {
			store.destroy?.();
		}
	});
});

it('retains accepted slots through storage and bounds the request id on terminal frames', async () => {
	const client = mockPgClient(), platform = mockPlatform(), ws = subscribedWs('room');
	const store = createPgReplay(client, { cleanupInterval: 0 });
	const gate = Promise.withResolvers(), reading = Promise.withResolvers();
	const original = client.query.bind(client);
	let reads = 0;
	await store.publish(platform, 'room', 'msg', 1);
	client.query = async (statement, ...args) => {
		if (statement?.text?.includes('SELECT c.current_seq')) {
			reads++;
			reading.resolve();
			await gate.promise;
		}
		return original(statement, ...args);
	};
	const boundary = '??'.repeat(128);
	const ids = [boundary, boundary + 'x', ...Array.from({ length: 62 }, (_, i) => i)];
	const pending = ids.map(id => store.replay(ws, 'room', 0, platform, id));
	try {
		// All 64 asked before the read was sent, so they share it.
		await reading.promise;
		await store.replay(ws, 'room', 0, platform, 'extra');
		expect(reads).toBe(1);
		expect(platform.sent.map(frame => frame.data)).toEqual([{ code: 'RATE_LIMITED', reqId: 'extra' }]);
	} finally {
		gate.resolve();
		await Promise.all(pending);
		store.destroy();
	}
	const endIds = platform.sent.filter(frame => frame.event === 'end').map(frame => frame.data?.reqId);
	expect(endIds).toHaveLength(64);
	expect(endIds).toContain(boundary);
	expect(endIds.filter(id => id === undefined)).toHaveLength(1);
	expect(endIds).not.toContain(boundary + 'x');
});

describeUWS('replay reads only what the connection holds under the wire-subscribe gate', () => {
	for (const backend of STORES) {
		describe(backend.name, () => {
			for (const { name, posture } of ARMED) {
				it(`${name}: a replay frame for an ungranted topic is denied and reads nothing`, async () => {
					const server = await start(backend.make(), posture);
					const c = await connect(server.wsUrl);

					c.send({ type: 'replay', topic: SECRET, since: 0, reqId: 7 });
					const answer = await c.waitFor(settled(SECRET, 7));

					expect(answer.event).toBe('denied');
					expect(answer.data.code).toBe('FORBIDDEN');
					expect(msgs(c.frames, SECRET)).toHaveLength(0);
				});

				it(`${name}: a replay frame for the granted topic still reads its history`, async () => {
					const server = await start(backend.make(), posture);
					const c = await connect(server.wsUrl);

					c.send({ type: 'replay', topic: GRANTED, since: 0, reqId: 8 });
					const answer = await c.waitFor(settled(GRANTED, 8));

					expect(answer.event).toBe('end');
					expect(msgs(c.frames, GRANTED).map((f) => f.data.data.order)).toEqual([1, 2, 3]);
				});

				it(`${name}: recover-on-subscribe of the granted topic still gap-fills`, async () => {
					const server = await start(backend.make(), posture);
					const c = await connect(server.wsUrl);

					c.send({ type: 'subscribe', topic: GRANTED, ref: 1, recover: { offset: 0 } });
					await c.waitFor((f) => f.type === 'subscribed' && f.topic === GRANTED);

					expect(replayFrames(c.frames, GRANTED).some((f) => f.event === 'denied')).toBe(false);
					expect(msgs(c.frames, GRANTED).map((f) => f.data.data.order)).toEqual([1, 2, 3]);
				});

				it(`${name}: a resume frame gap-fills the granted topic and nothing else`, async () => {
					const server = await start(backend.make(), posture);
					const c = await connect(server.wsUrl);

					c.send({ type: 'resume', sessionId: 's-1', lastSeenSeqs: { [GRANTED]: 0, [SECRET]: 0 } });
					await c.waitFor((f) => f.type === 'resumed');

					expect(msgs(c.frames, GRANTED).map((f) => f.data.data.order)).toEqual([1, 2, 3]);
					expect(msgs(c.frames, SECRET)).toHaveLength(0);
				});

				it(`${name}: subscribe-batch recover of the granted topic still gap-fills`, async () => {
					const server = await start(backend.make(), posture);
					const c = await connect(server.wsUrl);

					c.send({ type: 'subscribe-batch', topics: [GRANTED], ref: 2, recover: { [GRANTED]: { offset: 1 } } });
					await c.waitFor((f) => f.type === 'subscribed' && f.topic === GRANTED);

					expect(replayFrames(c.frames, GRANTED).some((f) => f.event === 'denied')).toBe(false);
					expect(msgs(c.frames, GRANTED).map((f) => f.data.data.order)).toEqual([2, 3]);
				});
			}

			for (const arming of [true, 'strict']) {
				it(`${arming === true ? 'legacy' : 'strict'} gate: recover-on-subscribe of a plugin-owned topic gap-fills while its hook settles`, async () => {
					const topic = OWNED + 'room';
					const batchTopic = OWNED + 'room-2';
					const server = await start(backend.make(), { authorizeWireSubscribe: arming, subscribe: ownedHooks.subscribe }, { topics: [topic, batchTopic] });
					const c = await connect(server.wsUrl);

					c.send({ type: 'subscribe', topic, ref: 1, recover: { offset: 0 } });
					await c.waitFor((f) => f.type === 'subscribed' && f.topic === topic);
					c.send({ type: 'subscribe-batch', topics: [batchTopic], ref: 2, recover: { [batchTopic]: { offset: 0 } } });
					await c.waitFor((f) => f.type === 'subscribed' && f.topic === batchTopic);

					for (const t of [topic, batchTopic]) {
						expect(replayFrames(c.frames, t).some((f) => f.event === 'denied')).toBe(false);
						expect(msgs(c.frames, t).map((f) => f.data.data.order)).toEqual([1, 2, 3]);
					}
				});
			}

			it('gate off: a resume frame gap-fills a server-granted topic outside the wire alphabet', async () => {
				const topic = 'chat:caf' + String.fromCharCode(0xe9);
				const server = await start(backend.make(), {}, { topics: [topic], grants: [topic] });
				const c = await connect(server.wsUrl);

				c.send({ type: 'resume', sessionId: 's-2', lastSeenSeqs: { [topic]: 0 } });
				await c.waitFor((f) => f.type === 'resumed');

				expect(msgs(c.frames, topic).map((f) => f.data.data.order)).toEqual([1, 2, 3]);
			});

			it('a replay frame holds its topic name to the wire alphabet', async () => {
				const topic = 'chat:caf' + String.fromCharCode(0xe9);
				const strict = await start(backend.make(), {}, { topics: [topic], grants: [topic] });
				const c = await connect(strict.wsUrl);
				c.send({ type: 'replay', topic, since: 0, reqId: 4 });
				const refused = await c.waitFor(settled(topic, 4));

				const open = await start(backend.make(), { allowNonAsciiTopics: true }, { topics: [topic], grants: [topic] });
				const d = await connect(open.wsUrl);
				d.send({ type: 'replay', topic, since: 0, reqId: 5 });
				const served = await d.waitFor(settled(topic, 5));

				expect(refused.event).toBe('denied');
				expect(refused.data.code).toBe('INVALID_TOPIC');
				expect(served.event).toBe('end');
				expect(msgs(d.frames, topic)).toHaveLength(3);
			});

			it('legacy gate with an app subscribe hook requires a confirmed grant', async () => {
				const posture = { authorizeWireSubscribe: true, subscribe: (ws, topic) => !topic.startsWith('tenant-b:') };
				const server = await start(backend.make(), posture);
				const c = await connect(server.wsUrl);

				c.send({ type: 'replay', topic: SECRET, since: 0, reqId: 1 });
				c.send({ type: 'replay', topic: 'tenant-c:orders', since: 0, reqId: 2 });
				const denied = await c.waitFor(settled(SECRET, 1));
				const ungranted = await c.waitFor(settled('tenant-c:orders', 2));

				// Even a permissive hook cannot authorize an observer before membership.
				expect(denied.event).toBe('denied');
				expect(ungranted.event).toBe('denied');
				expect(ungranted.data.code).toBe('FORBIDDEN');
				expect(msgs(c.frames, 'tenant-c:orders')).toHaveLength(0);
			});

			it('a direct replay still needs membership with the wire grant gate disabled', async () => {
				const server = await start(backend.make(), {});
				const c = await connect(server.wsUrl);

				c.send({ type: 'replay', topic: SECRET, since: 0, reqId: 3 });
				const answer = await c.waitFor(settled(SECRET, 3));

				expect(answer.event).toBe('denied');
				expect(msgs(c.frames, SECRET)).toHaveLength(0);
			});
		});
	}
});
