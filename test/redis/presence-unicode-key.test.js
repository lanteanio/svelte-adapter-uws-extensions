import { afterEach, describe, expect, it, vi } from 'vitest';
import { createPresence } from '../../src/redis/presence.js';
import { createPresence as createMemoryPresence } from 'svelte-adapter-uws/plugins/presence';
import { createMetrics } from '../../src/prometheus/index.js';
import { WS_SUBSCRIPTIONS } from '../../src/shared/ws-subscriptions.js';
import { createReservedFieldWarner } from '../../src/redis/presence/field-policy.js';
import { mockRedisClient } from '../../src/testing/mock-redis.js';

let uWS;
try { uWS = (await import('svelte-adapter-uws/internal/native')).default; } catch { uWS = null; }
if (!uWS && process.env.REQUIRE_UWS === '1') throw new Error('uWebSockets.js is required');
const describeUWS = uWS ? describe : describe.skip;
const ROOM = 'unicode-presence';
const TOPIC = '__presence:' + ROOM;
const cleanups = [];

afterEach(async () => {
	for (const cleanup of cleanups.splice(0).reverse()) await cleanup();
	vi.restoreAllMocks();
});

async function connect(url) {
	const { WebSocket } = await import('ws');
	const ws = new WebSocket(url);
	const messages = [];
	ws.on('message', (raw, binary) => {
		if (!binary) messages.push(JSON.parse(raw.toString()));
	});
	await new Promise((resolve, reject) => {
		ws.once('open', resolve);
		ws.once('error', reject);
	});
	cleanups.push(() => ws.close());
	return {
		send: (message) => ws.send(JSON.stringify(message)),
		async waitFor(predicate) {
			await expect.poll(() => messages.find(predicate), { timeout: 3000 }).toBeDefined();
			return messages.find(predicate);
		}
	};
}

async function start(redis, key, clientUpdateFields) {
	const { createTestServer } = await import('svelte-adapter-uws/testing');
	const presence = createPresence(redis, { key, clientUpdateFields, topicThrottle: 0, binary: false });
	const server = await createTestServer({
		handler: {
			upgrade({ url }) { return { [key]: new URL('http://test' + url).searchParams.get('id') }; },
			subscribe(_ws, topic) { return topic === ROOM ? null : 'FORBIDDEN'; },
			async message(ws, { data, platform }) {
				const msg = JSON.parse(Buffer.from(data).toString('utf8'));
				if (msg.type === 'server-join') await presence.join(ws, ROOM, platform);
				else if (msg.type === 'server-update') await presence.update(ws, ROOM, msg.fields, platform);
				else await presence.hooks.message(ws, { data, msg, platform });
				if (msg.ref) ws.send(JSON.stringify({ type: 'ack', ref: msg.ref }));
			},
			close(ws, { platform }) { return presence.hooks.close(ws, { platform }); }
		}
	});
	cleanups.push(() => presence.destroy(), () => server.close());
	return server;
}

async function subscribeRoom(client) {
	client.send({ type: 'subscribe', topic: ROOM, ref: 'room' });
	expect(await client.waitFor((frame) => frame.ref === 'room')).toMatchObject({ type: 'subscribed' });
}

async function snapshot(server) {
	const client = await connect(server.wsUrl + '?id=observer');
	await subscribeRoom(client);
	client.send({ type: 'presence-snapshot', topic: ROOM });
	const state = await client.waitFor((m) => m.topic === TOPIC && m.event === 'state');
	return { client, state: state.data };
}

describeUWS('wire subscription to a Redis presence tap', () => {
	it('refuses the tap at the cap and admits it after a slot opens', async () => {
		const { createTestServer } = await import('svelte-adapter-uws/testing');
		const tracker = createPresence(mockRedisClient('presence-cap:'), {});
		let socket;
		let first = true;
		const verdicts = [];
		const server = await createTestServer({
			allowSystemTopicSubscribe: true,
			handler: {
				async subscribe(ws, topic, context) {
					if (topic !== TOPIC) return topic === ROOM ? null : 'FORBIDDEN';
					socket = ws;
					if (first) {
						first = false;
						const subscriptions = ws.getUserData()[WS_SUBSCRIPTIONS];
						for (let i = 0; subscriptions.size < 65536; i++) subscriptions.add('cap:' + i);
					}
					const answer = await tracker.hooks.subscribe(ws, topic, context);
					verdicts.push(answer);
					return answer;
				},
				close: tracker.hooks.close
			}
		});
		cleanups.push(() => tracker.destroy(), () => server.close());
		const client = await connect(server.wsUrl);
		await subscribeRoom(client);
		client.send({ type: 'subscribe', topic: TOPIC, ref: 1 });
		expect(await client.waitFor(frame => frame.ref === 1)).toMatchObject({ type: 'subscribe-denied', reason: 'RATE_LIMITED' });
		expect(verdicts).toEqual(['RATE_LIMITED']);
		expect(socket.isSubscribed(TOPIC)).toBe(false);
		socket.getUserData()[WS_SUBSCRIPTIONS].delete('cap:0');
		client.send({ type: 'subscribe', topic: TOPIC, ref: 2 });
		expect(await client.waitFor(frame => frame.ref === 2)).toMatchObject({ type: 'subscribed' });
		expect(socket.isSubscribed(TOPIC)).toBe(true);
	});

	it('reports participant cap refusal like the adapter on the wire and on direct join', async () => {
		const { createTestServer } = await import('svelte-adapter-uws/testing');
		const redis = mockRedisClient('presence-join-cap:');
		const metrics = createMetrics();
		const tracker = createPresence(redis, { metrics, binary: false });
		const memory = createMemoryPresence({ binary: false });
		const directErrors = [];
		let socket;
		let fillDuringJoin = false;
		const originalHgetall = redis.redis.hgetall.bind(redis.redis);
		redis.redis.hgetall = async (...args) => {
			const res = await originalHgetall(...args);
			if (fillDuringJoin && socket) {
				fillDuringJoin = false;
				socket.getUserData()[WS_SUBSCRIPTIONS].add('cap:mid-join');
			}
			return res;
		};
		const server = await createTestServer({
			handler: {
				upgrade() { return { id: 'u1' }; },
				async subscribe(ws, topic, context) {
					socket = ws;
					if (topic !== ROOM) return 'FORBIDDEN';
					return await tracker.hooks.subscribe(ws, topic, context);
				},
				async message(ws, { data, platform }) {
					socket = ws;
					const msg = JSON.parse(Buffer.from(data).toString('utf8'));
					if (msg.type === 'fill') {
						const subs = ws.getUserData()[WS_SUBSCRIPTIONS];
						for (let i = 0; subs.size < msg.count; i++) subs.add('cap:' + i);
						ws.send(JSON.stringify({ type: 'ack', ref: msg.ref }));
					} else if (msg.type === 'arm-mid-join') {
						fillDuringJoin = true;
						ws.send(JSON.stringify({ type: 'ack', ref: msg.ref }));
					} else if (msg.type === 'direct-join') {
						try {
							await tracker.join(ws, ROOM, platform);
							memory.join(ws, ROOM, platform);
						} catch (err) {
							directErrors.push(err);
						}
						ws.send(JSON.stringify({ type: 'ack', ref: msg.ref }));
					} else if (msg.type === 'free') {
						const subs = ws.getUserData()[WS_SUBSCRIPTIONS];
						subs.delete('cap:0');
						subs.delete('cap:1');
						subs.delete('cap:mid-join');
						ws.send(JSON.stringify({ type: 'ack', ref: msg.ref }));
					}
				},
				close: tracker.hooks.close
			}
		});
		cleanups.push(() => { redis.redis.hgetall = originalHgetall; }, () => tracker.destroy(), () => memory.clear?.(), () => server.close());

		const client = await connect(server.wsUrl);
		// 1. Direct join on an open socket already at the 65536 subscription cap matches the adapter (no WsClosedError).
		client.send({ type: 'fill', count: 65536, ref: 10 });
		await client.waitFor(frame => frame.ref === 10);
		client.send({ type: 'direct-join', ref: 11 });
		await client.waitFor(frame => frame.ref === 11);
		expect(directErrors).toEqual([]);
		expect(socket.isSubscribed(TOPIC)).toBe(false);
		expect(await tracker.count(ROOM)).toBe(0);
		expect(memory.count(ROOM)).toBe(0);

		// 2. Wire subscribe to ROOM that hits the cap mid-join answers RATE_LIMITED (not INTERNAL_ERROR).
		socket.getUserData()[WS_SUBSCRIPTIONS].delete('cap:0');
		client.send({ type: 'arm-mid-join', ref: 12 });
		await client.waitFor(frame => frame.ref === 12);
		client.send({ type: 'subscribe', topic: ROOM, ref: 13 });
		expect(await client.waitFor(frame => frame.ref === 13)).toMatchObject({ type: 'subscribe-denied', topic: ROOM, reason: 'RATE_LIMITED' });
		expect(socket.isSubscribed(ROOM)).toBe(false);
		expect(socket.isSubscribed(TOPIC)).toBe(false);
		expect(await tracker.count(ROOM)).toBe(0);

		const out = await metrics.serialize();
		expect(out).toMatch(/presence_joins_aborted_total\{reason="rate_limited",topic="all"\}\s+2/);
		expect(out).not.toMatch(/reason="ws_closed"/);

		// 3. After freeing slots, subscribing to ROOM succeeds and joins presence.
		client.send({ type: 'free', ref: 14 });
		await client.waitFor(frame => frame.ref === 14);
		client.send({ type: 'subscribe', topic: ROOM, ref: 15 });
		expect(await client.waitFor(frame => frame.ref === 15)).toMatchObject({ type: 'subscribed', topic: ROOM });
		expect(socket.isSubscribed(ROOM)).toBe(true);
		expect(socket.isSubscribed(TOPIC)).toBe(true);
		expect(await tracker.count(ROOM)).toBe(1);
	});
});

describeUWS('Redis presence identity names over WebSocket', () => {
	it.each([
		{ label: 'Unicode-only identity', key: '\u7528\u6237', allowed: ['\u72b6\u6001', '...'], aliases: [] },
		{ label: 'Unicode case stays exact', key: '\u00c4', allowed: ['\u00e4', '\u00d6'], aliases: [] },
		{ label: 'punctuation-only identity', key: '---', allowed: ['...', '\u03a9'], aliases: [] },
		{ label: 'Kelvin sign folds to ASCII', key: '\u212aey', allowed: ['\u72b6\u6001', '...'], aliases: ['K-e_y', 'KEY'] },
		{ label: 'ASCII identity keeps aliases', key: 'userKey', allowed: ['\u72b6\u6001', '...'], aliases: ['USER_KEY'] }
	])('$label preserves identity across local and relayed delivery', async ({ key, allowed, aliases }) => {
		const warning = vi.spyOn(console, 'warn').mockImplementation(() => {});
		const redis = mockRedisClient('unicode:');
		const local = await start(redis, key);
		const remote = await start(redis, key);
		const { client: localObserver } = await snapshot(local);
		const { client: remoteObserver } = await snapshot(remote);
		const participant = await connect(local.wsUrl + '?id=participant');
		participant.send({ type: 'server-join' });
		for (const observer of [localObserver, remoteObserver]) {
			await observer.waitFor((m) => m.topic === TOPIC && m.event === 'diff' && m.data.joins?.participant);
		}
		const expected = { ...Object.fromEntries(allowed.map((name) => [name, 'server-value'])), status: 'ready' };
		participant.send({ type: 'server-update', fields: {
			[key]: 'forged', ...Object.fromEntries(aliases.map((name) => [name, 'forged'])),
			...expected, '__\u72b6\u6001': 'private', constructor: 'private', email: 'private'
		} });
		for (const observer of [localObserver, remoteObserver]) {
			const diff = await observer.waitFor((m) => m.topic === TOPIC && m.event === 'diff' && m.data.updates?.participant?.status === 'ready');
			expect(diff.data.updates.participant).toEqual(expected);
		}
		expect((await snapshot(remote)).state.participant).toEqual({ [key]: 'participant', ...expected });
		const lines = warning.mock.calls.map(([message]) => String(message)).filter((m) => m.includes('presence.update():'));
		expect(lines).toHaveLength(1);
		expect(lines[0]).not.toMatch(/[^\x20-\x7e]/);

		participant.send({ type: 'presence-update', topic: ROOM, fields: { [allowed[0]]: 'wire-value', status: 'wire-value' }, ref: 'denied' });
		await participant.waitFor((m) => m.type === 'ack' && m.ref === 'denied');
		expect((await snapshot(remote)).state.participant).toEqual({ [key]: 'participant', ...expected });
	});

	it('keeps explicit Unicode allowlists exact on wire updates', async () => {
		const key = '\u7528\u6237';
		const allowed = '\u00c4';
		const redis = mockRedisClient('unicode-list:');
		const local = await start(redis, key, [allowed]);
		const remote = await start(redis, key, [allowed]);
		const { client: observer } = await snapshot(remote);
		const participant = await connect(local.wsUrl + '?id=participant');
		participant.send({ type: 'server-join' });
		await observer.waitFor((m) => m.event === 'diff' && m.data.joins?.participant);
		participant.send({ type: 'presence-update', topic: ROOM, fields: { [key]: 'forged', [allowed]: 'ready', '\u00e4': 'excluded', status: 'excluded' } });
		const diff = await observer.waitFor((m) => m.event === 'diff' && m.data.updates?.participant?.[allowed] === 'ready');
		expect(diff.data.updates.participant).toEqual({ [allowed]: 'ready' });
		expect((await snapshot(remote)).state.participant).toEqual({ [key]: 'participant', [allowed]: 'ready' });
	});
});

it('warns only for the exact empty-fold identity and deduplicates it', () => {
	vi.stubEnv('NODE_ENV', 'test');
	try {
		const warning = vi.spyOn(console, 'warn').mockImplementation(() => {});
		const warn = createReservedFieldWarner('\u7528\u6237');
		for (const field of ['...', '\u72b6\u6001', '__\u72b6\u6001', '\u7528\u6237', '\u7528\u6237']) warn(field);
		expect(warning).toHaveBeenCalledTimes(1);
		expect(warning.mock.calls[0][0]).toContain("field '??' is reserved");
	} finally { vi.unstubAllEnvs(); }
});
