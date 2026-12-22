import { nativeTestServer } from '../helpers/capabilities.js';
import { snapshotRows, storageKey } from '../../helpers/cursor-erasure.js';
import { afterEach, expect, it } from 'vitest';
import { createHash, randomUUID } from 'node:crypto';
import { ERASE_FIELD, ERASE_SCRIPT, REMOVE_SNAPSHOT_SCRIPT, PREPARE_SNAPSHOT, SNAPSHOT_SCRIPT, erasureStateKey } from '../../../src/redis/cursor/erase.js';
import { WebSocket } from 'ws';
import { CLEANUP_SCRIPT, READ_REDIS_NOW } from '../../../src/shared/scripts.js';
import { createTestServer } from 'svelte-adapter-uws/testing';
import { createBackendClient, resetBackendKeys } from '../helpers/backend.js';
import { createCursor } from '../../../src/redis/cursor.js';
import { mockPlatform } from '../../helpers/mock-platform.js';
import { mockWs } from '../../helpers/mock-ws.js';

const sockets = [], servers = [], trackers = [], clients = [];
afterEach(async () => {
	for (const ws of sockets.splice(0)) ws.terminate();
	const results = await Promise.allSettled(servers.splice(0).map(server => server.close()));
	for (const tracker of trackers.splice(0)) tracker.destroy();
	for (const client of clients.splice(0)) {
		results.push(...await Promise.allSettled([resetBackendKeys(client)]));
		results.push(...await Promise.allSettled([client.quit()]));
	}
	const errors = results.filter(result => result.status === 'rejected').map(result => result.reason);
	if (errors.length) throw new AggregateError(errors, 'Cursor erasure cleanup failed');
});

async function waitFor(read, label) {
	const deadline = Date.now() + 10000;
	while (!await read()) {
		if (Date.now() >= deadline) throw new Error('Timed out waiting for ' + label);
		await new Promise(resolve => setTimeout(resolve, 5));
	}
}
async function connect(server, id) {
	const ws = server.track(new WebSocket(server.wsUrl, { headers: { 'x-id': id } })); sockets.push(ws);
	const frames = [], state = { error: null };
	const append = frame => { if (frame.type === 'batch') for (const entry of frame.events) append(entry); else frames.push(frame); };
	ws.on('message', (data, binary) => { if (!binary) { try { append(JSON.parse(data.toString())); } catch (error) { state.error = error; } } });
	ws.on('error', error => { state.error = error; });
	await waitFor(() => { if (state.error) throw state.error; return ws.readyState === WebSocket.OPEN; }, 'connection');
	const attaching = server.cursorAttachments.get(id);
	expect(attaching, 'server-side cursor attach for ' + id).toBeInstanceOf(Promise);
	await attaching;
	return { ws, frames, state };
}
async function subscribe(client, topic) {
	const ref = randomUUID(); client.ws.send(JSON.stringify({ type: 'subscribe', topic, ref }));
	await waitFor(() => { if (client.state.error) throw client.state.error; return client.frames.some(frame => frame.type === 'subscribed' && frame.ref === ref); }, 'subscription');
}

async function cursorServer(tracker, topic) {
	const attachments = new Map();
	const server = await createTestServer({ handler: {
		...tracker.hooks,
		upgrade: ({ headers }) => ({ id: headers['x-id'] }),
		open(ws, { platform }) {
			const attaching = tracker.attach(ws, topic, platform);
			attachments.set(ws.getUserData().id, attaching);
			return attaching;
		},
		subscribe(_ws, name) { return name === topic ? null : 'FORBIDDEN'; }
	} });
	server.cursorAttachments = attachments;
	servers.push(server);
	return server;
}

it.runIf(nativeTestServer)('removes an erased cursor from real local and remote WebSocket observers', async () => {
	const id = randomUUID(), topic = 'erase-' + id, prefix = 'cursor-erase:' + id + ':';
	const localClient = createBackendClient({ keyPrefix: prefix }), peerClient = createBackendClient({ keyPrefix: prefix }); clients.push(localClient, peerClient);
	const make = client => {
		const t = createCursor(client, {
			binary: false, throttle: 0, topicThrottle: 16, snapshotIntervalMs: 0,
			select: ({ id }) => ({ id, name: 'Ann\ud83d' })
		});
		trackers.push(t);
		return t;
	};
	const local = make(localClient), peer = make(peerClient);
	const a = await cursorServer(local, topic), b = await cursorServer(peer, topic);
	const observer = await connect(a, 'observer'), remote = await connect(b, 'remote'), victim = await connect(a, 'erased');
	await Promise.all([subscribe(observer, topic), subscribe(remote, topic), subscribe(victim, topic)]);
	const nativeVictim = [...a.wsConnections].find(ws => ws.getUserData().id === 'erased');
	local.update(nativeVictim, topic, { x: 10 }, a.platform);
	const key = await (async () => { let key; await waitFor(async () => { key = (await local.list(topic)).find(entry => entry.user.id === 'erased')?.key; return !!key; }, 'persisted cursor'); return key; })();
	const moved = client => client.frames.some(frame => frame.topic === '__cursor:' + topic && ((frame.event === 'update' && frame.data.key === key) || (frame.event === 'bulk' && frame.data.some(entry => entry.key === key))));
	await waitFor(() => moved(observer) && moved(remote), 'local and peer cursor delivery');
	expect(await peer.list(topic)).toContainEqual(expect.objectContaining({ key, user: { id: 'erased', name: 'Ann\ud83d' } }));
	expect(await local.purgeUser(null, 'erased')).toBe(1);
	const removed = client => client.frames.filter(frame => frame.topic === '__cursor:' + topic && frame.event === 'remove' && frame.data.key === key);
	await waitFor(() => removed(observer).length && removed(remote).length, 'erasure on both native observers');
	expect(removed(observer)).toHaveLength(1); expect(removed(remote)).toHaveLength(1);
	expect(await localClient.redis.hget(localClient.key('cursor:{' + topic + '}'), key)).toBeNull();
	expect(await localClient.redis.get(erasureStateKey(localClient.key('cursor:{' + topic + '}')))).toBe('1');
});

it.each(['object', 'array'])('protects a formatted %s snapshot from stale removal', async shape => {
	const client = createBackendClient({ keyPrefix: 'cursor-space:' + randomUUID() + ':' }); clients.push(client);
	const hash = client.key('cursor:{room}');
	const user = { id: 'alice' }, data = { activation: 1, label: 'x,"]}' }, ts = Date.now();
	const row = shape === 'object' ? { user, activation: 2, data, ts } : [user, data, 2, ts, true];
	const raw = '\r\n' + JSON.stringify(row, null, 2).replace('"activation"', '"activ\\u0061tion" \t') + '\n ';
	await client.redis.hset(hash, 'a', raw);
	expect(await client.redis.eval(REMOVE_SNAPSHOT_SCRIPT, 1, hash, 'a', 1)).toBe(-1);
	expect(await client.redis.hget(hash, 'a')).toBe(raw);
	expect(await client.redis.eval(REMOVE_SNAPSHOT_SCRIPT, 1, hash, 'a', 2)).toBe(1);
});

it('erases an exact cursor snapshot with an unpaired surrogate and fences stale removals', async () => {
	const client = createBackendClient({ keyPrefix: 'cursor-json:' + randomUUID() + ':' }); clients.push(client);
	const tracker = createCursor(client); trackers.push(tracker);
	const hash = client.key('cursor:{room}'), user = { id: 'alice', name: 'Ann\ud83d' };
	const ts = await client.redis.eval(READ_REDIS_NOW, 1, hash), data = { x: 1, label: '\ude00', activation: 100, ts: 1 };
	const first = JSON.stringify({ user, data, activation: 1, ts });
	const second = JSON.stringify([user, data, 2, ts, true]);
	const other = JSON.stringify({ user: 'bob', data, activation: 1, ts });
	const stale = JSON.stringify([user, data, 1, ts - 120000, false]);
	await client.redis.hset(hash, 'a', first, 'b', second, 'c', other, 'expired', stale);
	expect(await client.redis.eval(CLEANUP_SCRIPT, 1, hash, 60000)).toBe(1);
	expect(await client.redis.hget(hash, 'expired')).toBeNull();
	expect(await tracker.purgeUser(null, 'alice')).toBe(2);
	expect(await client.redis.hmget(hash, 'a', 'b', 'c')).toEqual([null, null, other]);
	expect(await tracker.purgeUser(null, 'alice')).toBe(0);
	const write = activation => client.redis.eval(SNAPSHOT_SCRIPT, 1, hash, ERASE_FIELD, 60, 'a', JSON.stringify({ user, data, activation }));
	expect(await write(1)).toBe(0);
	expect(await write(2)).toBe(1);
	expect(await client.redis.eval(REMOVE_SNAPSHOT_SCRIPT, 1, hash, 'a', 1)).toBe(-1);
	expect(JSON.parse(await client.redis.hget(hash, 'a'))).toMatchObject({ user, data, activation: 2 });
});

it('rechecks the activation and user of an unseen cursor before erasing it', async () => {
	const client = createBackendClient({ keyPrefix: 'cursor-race:' + randomUUID() + ':' }); clients.push(client);
	const hash = client.key('cursor:{race}'), id = 'a\ud83d';
	const user = { userId: id, name: '\ude00', nested: { id: 'bob' } };
	const raw = JSON.stringify([user, { id: 'bob', activation: 1 }, 2, Date.now(), true]);
	await client.redis.hset(hash, 'field', raw);
	const erase = (target, activation, observed = '') => client.redis.eval(ERASE_SCRIPT, 1, hash,
		'field', ERASE_FIELD + 'field', 'subject', observed, '', JSON.stringify(target), '1', 60,
		client.key('cursor:events'), '{}', randomUUID(), activation);
	expect(await erase(id, 1)).toBe(0);
	expect(await erase('bob', 2)).toBe(0);
	expect(await erase('a\ufffd', 2)).toBe(0);
	expect(await erase(id, 2, JSON.stringify({ user, activation: 2 }))).toBe(-1);
	expect(await client.redis.hget(hash, 'field')).toBe(raw);
	expect(await erase(id, 2)).toEqual([1, '2']);
	expect(await client.redis.hget(hash, 'field')).toBeNull();
});

it('does not share a pre-erasure read after a peer withdrawal', async () => {
	const keyPrefix = 'cursor-read:' + randomUUID() + ':';
	const originClient = createBackendClient({ keyPrefix }), peerClient = createBackendClient({ keyPrefix });
	clients.push(originClient, peerClient);
	const options = { binary: false, throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0 };
	const origin = createCursor(originClient, options), peer = createCursor(peerClient, options);
	trackers.push(origin, peer);
	const mover = mockWs({ id: 'alice' }), observer = mockWs({ id: 'other' });
	const local = mockPlatform(), remote = mockPlatform();
	await origin.attach(mover, 'room', local);
	await peer.attach(observer, 'room', remote);
	origin.update(mover, 'room', { x: 7 }, local);
	await waitFor(async () => (await peer.list('room')).length === 1, 'persisted peer cursor');
	const redis = peerClient.redis, hash = peerClient.key('cursor:{room}');
	const get = redis.hgetall.bind(redis);
	// Generation reads recheck the anchor after reading the stored positions.
	const last = await storageKey(redis, hash) === hash ? 1 : 2;
	const previous = Promise.withResolvers(), replacement = Promise.withResolvers();
	let reads = 0, held = false;
	redis.hgetall = async key => {
		const rows = await get(key);
		if (key === hash) {
			reads++;
			if (reads === last) { held = true; await previous.promise; }
			else if (reads === last + 1) await replacement.promise;
		}
		return rows;
	};
	try {
		const old = peer.list('room');
		await waitFor(() => held, 'old hash reply');
		expect(await origin.purgeUser(null, 'alice')).toBe(1);
		await waitFor(() => remote.published.some(frame => frame.event === 'remove'), 'peer removal');
		const fresh = peer.list('room');
		previous.resolve();
		await old;
		const concurrent = peer.list('room');
		replacement.resolve();
		expect(await fresh).toEqual([]);
		expect(await concurrent).toEqual([]);
		expect(reads).toBe(last + 1);
	} finally {
		previous.resolve();
		replacement.resolve();
		redis.hgetall = get;
	}
});

it.runIf(nativeTestServer)('keeps peer movement withdrawn through erasure until a fresh join', async () => {
	const topic = 'board', prefix = 'cursor-erase:' + randomUUID() + ':';
	const options = { binary: false, throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0 };
	const worker = () => {
		const client = createBackendClient({ keyPrefix: prefix });
		const tracker = createCursor(client, options);
		clients.push(client);
		trackers.push(tracker);
		return { client, tracker };
	};
	const origin = worker(), observer = worker(), eraser = worker();
	const sender = await cursorServer(origin.tracker, topic);
	const receiver = await cursorServer(observer.tracker, topic);
	const watching = await connect(receiver, 'observer');
	const moving = await connect(sender, 'mover');
	const other = await connect(sender, 'other');
	await Promise.all([subscribe(watching, topic), subscribe(moving, topic), subscribe(other, topic)]);
	const socketOf = id => [...sender.wsConnections].find(ws => ws.getUserData().id === id);
	const mover = socketOf('mover'), bystander = socketOf('other');
	const moves = () => watching.frames.flatMap(frame => frame.topic !== '__cursor:' + topic
		? [] : frame.event === 'update' ? [frame.data] : frame.event === 'bulk' ? frame.data : []);
	origin.tracker.update(mover, topic, { x: 1 }, sender.platform);
	await waitFor(() => moves().some(move => move.data.x === 1), 'first peer move');
	const key = moves().find(move => move.data.x === 1).key;
	const hash = origin.client.key('cursor:{' + topic + '}');
	await waitFor(async () => (await snapshotRows(origin.client.redis, hash))[key], 'stored movement');

	const transport = origin.client.redis;
	const send = transport.sendCommand;
	const proceed = Promise.withResolvers(), forwarded = Promise.withResolvers();
	let held = false;
	transport.sendCommand = function (command, ...args) {
		if (command.name !== 'publish' || command.args[0] !== origin.client.key('cursor:events')) {
			return send.call(this, command, ...args);
		}
		const frame = JSON.parse(command.args[1]);
		if (frame.event !== 'update' || frame.payload.key !== key || frame.payload.data.x !== 2) {
			return send.call(this, command, ...args);
		}
		held = true;
		const submitted = proceed.promise.then(() => send.call(this, command, ...args));
		submitted.then(forwarded.resolve, forwarded.reject);
		return submitted;
	};
	try {
		origin.tracker.update(mover, topic, { x: 2 }, sender.platform);
		await waitFor(() => held, 'outbound movement');
		expect(await eraser.tracker.purgeUser(null, 'mover')).toBe(1);
		const removed = connection => connection.frames.some(frame => frame.event === 'remove' && frame.data.key === key);
		await waitFor(() => removed(watching) && removed(moving), 'peer removal');
		proceed.resolve();
		await forwarded.promise;
		origin.tracker.update(bystander, topic, { x: 3 }, sender.platform);
		await waitFor(() => moves().some(move => move.data.x === 3), 'subsequent unrelated movement');
		expect(moves().filter(move => move.key === key).map(move => move.data.x)).toEqual([1]);

		origin.tracker.update(mover, topic, { x: 4 }, sender.platform);
		await waitFor(() => moves().some(move => move.key === key && move.data.x === 4), 'fresh movement');
		const joins = watching.frames.filter(frame => frame.event === 'join' && frame.data.key === key);
		expect(joins).toHaveLength(2);
		expect(moves().filter(move => move.key === key).map(move => move.data.x)).toEqual([1, 4]);
	} finally {
		proceed.resolve();
		transport.sendCommand = send;
	}
});

it.each([0, 25])('keeps a cursor erased when a submitted write arrives after a peer purge (interval %i)', async snapshotIntervalMs => {
	const prefix = 'cursor-erase:' + randomUUID() + ':';
	const originClient = createBackendClient({ keyPrefix: prefix }), peerClient = createBackendClient({ keyPrefix: prefix });
	clients.push(originClient, peerClient);
	const options = { binary: false, throttle: 0, topicThrottle: 0, snapshotIntervalMs };
	const origin = createCursor(originClient, options), peer = createCursor(peerClient, options);
	trackers.push(origin, peer);
	const p = mockPlatform(), q = mockPlatform(), mover = mockWs({ id: 'mover' });
	const topic = 'board', hash = originClient.key('cursor:{board}');
	await origin.attach(mover, topic, p);
	await peer.attach(mockWs({ id: 'observer' }), topic, q);
	origin.update(mover, topic, { x: 1 }, p);
	const key = p.sent.find(frame => frame.event === 'you').data.key;
	await waitFor(async () => (await snapshotRows(originClient.redis, hash))[key], 'first stored snapshot');
	const lane = await storageKey(originClient.redis, hash);
	expect(lane).not.toBe(hash);
	const other = mockWs({ id: 'other' });
	origin.update(other, topic, { x: 10 }, p);
	await waitFor(async () => (await peer.list(topic)).length === 2, 'second mover');
	const proceed = Promise.withResolvers(), written = Promise.withResolvers();
	const pipeline = originClient.redis.pipeline;
	let held = false;
	originClient.redis.pipeline = function (...args) {
		const pipe = pipeline.apply(this, args);
		const exec = pipe.exec, hset = pipe.hset;
		let writesSnapshot = false;
		pipe.hset = function (hash, ...fields) {
			if (hash === lane) writesSnapshot = true;
			return hset.call(this, hash, ...fields);
		};
		pipe.exec = function (...params) {
			if (held || !writesSnapshot) return exec.apply(this, params);
			held = true;
			const result = proceed.promise.then(() => exec.apply(this, params));
			result.then(written.resolve, written.reject);
			return result;
		};
		return pipe;
	};
	try {
		origin.update(mover, topic, { x: 2 }, p);
		origin.update(other, topic, { x: 11 }, p);
		await waitFor(() => held, 'submitted snapshot');
		expect(await peer.purgeUser(null, 'mover')).toBe(1);
		proceed.resolve();
		expect((await written.promise)[0][0]?.message).toContain('WRONGTYPE');
		expect(await originClient.redis.get(lane)).toMatch(/^retired:\d+$/);
		await waitFor(async () => await originClient.redis.pttl(lane) > 30000, 'restored retirement window');
		expect(await originClient.redis.hget(hash, key)).toBeNull();
		await waitFor(async () => (await peer.list(topic)).some(row => row.data.x === 11), 'unaffected move');
		expect((await peer.list(topic)).map(row => row.user.id)).toEqual(['other']);
	} finally {
		proceed.resolve();
		originClient.redis.pipeline = pipeline;
	}
});

it.each(['active generation', 'retained hash'])('keeps a full receipt lifetime when erasure retires a nearly expired %s', async mode => {
	const client = createBackendClient({ keyPrefix: 'cursor-erase:' + randomUUID() + ':' }); clients.push(client);
	const { redis } = client;
	const cursor = createCursor(client, { ttlSeconds: 30 }); trackers.push(cursor);
	const hash = client.key('cursor:{board}'), state = erasureStateKey(hash);
	const key = hash + ':' + randomUUID().slice(0, 22);
	const field = 'writer:1', row = { user: 'mover', activation: 1, data: { x: 1 } };
	const retained = mode === 'retained hash';
	if (retained) {
		const ts = await redis.eval(READ_REDIS_NOW, 1, hash);
		await redis.hset(hash, field, JSON.stringify({ ...row, ts }));
	} else {
		await redis.eval(PREPARE_SNAPSHOT, 3, hash, state, key, 30);
		await redis.eval(SNAPSHOT_SCRIPT, 3, hash, state, key, ERASE_FIELD, 30, field, JSON.stringify(row));
	}
	const keys = retained ? [1, hash] : [3, hash, state, key];
	const [, , issued, nonce] = await redis.eval(PREPARE_SNAPSHOT, 3, hash, state, key, 30);
	const marker = retained ? ERASE_FIELD + nonce + '.' + issued : ERASE_FIELD;
	const delayed = () => redis.pipeline().eval(SNAPSHOT_SCRIPT, ...keys, marker, 30, field, JSON.stringify(row));
	const queued = delayed();
	expect(await redis.pexpire(retained ? hash : key, 2500)).toBe(1);
	expect(await cursor.purgeUser(null, 'mover')).toBe(1);
	const remaining = await redis.pttl(hash);
	await new Promise(resolve => setTimeout(resolve, 2600));
	expect(await queued.exec()).toEqual([[null, 0]]);
	expect(remaining).toBeGreaterThan(15000);
	expect(await redis.hget(hash, field)).toBeNull();
	expect(await cursor.list('board')).toEqual([]);
	if (!retained) {
		// Even after the receipt and tombstone are gone a renewal has authority
		// only over the generation that admitted this writer.
		await redis.del(hash, state, key);
		expect(await delayed().exec()).toEqual([[null, 0]]);
		expect(await redis.exists(hash, key)).toBe(0);
	}
});

it('stores both first moves when two sockets concurrently discover a peer generation', async () => {
	const keyPrefix = 'cursor-erase:' + randomUUID() + ':';
	const create = () => {
		const client = createBackendClient({ keyPrefix }); clients.push(client);
		const tracker = createCursor(client, { binary: false, throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0 });
		trackers.push(tracker);
		return tracker;
	};
	const origin = create(), writer = create(), observer = create();
	const platform = mockPlatform();
	origin.update(mockWs({ id: 'existing' }), 'board', { x: 1 }, platform);
	await waitFor(async () => (await observer.list('board')).length === 1, 'peer generation');
	writer.update(mockWs({ id: 'first' }), 'board', { x: 2 }, platform);
	writer.update(mockWs({ id: 'second' }), 'board', { x: 3 }, platform);
	await waitFor(async () => (await observer.list('board')).length === 3, 'both new movers');
	expect((await observer.list('board')).map(row => row.data.x).sort()).toEqual([1, 2, 3]);
});

it('retains the newest positions of unaffected movers across a concurrent generation retirement', async () => {
	const client = createBackendClient({ keyPrefix: 'cursor-erase:' + randomUUID() + ':' }); clients.push(client);
	const { redis } = client;
	const cursor = createCursor(client); trackers.push(cursor);
	const hash = client.key('cursor:{board}'), state = erasureStateKey(hash);
	const key = hash + ':' + randomUUID().slice(0, 22);
	const row = (user, x) => JSON.stringify({ user, activation: 1, data: { x } });
	await redis.eval(PREPARE_SNAPSHOT, 3, hash, state, key, 30);
	await redis.eval(SNAPSHOT_SCRIPT, 3, hash, state, key, ERASE_FIELD, 30, 'a', row('victim', 1), 'b', row('kept', 2));
	const pending = redis.pipeline().eval(SNAPSHOT_SCRIPT, 3, hash, state, key, ERASE_FIELD, 30,
		'a', row('victim', 3), 'b', row('kept', 4), 'c', row('new', 5));
	expect(await cursor.purgeUser(null, 'victim')).toBe(1);
	expect(await pending.exec()).toEqual([[null, 2]]);
	expect(await redis.hget(hash, 'a')).toBeNull();
	expect((await cursor.list('board')).map(row => row.data.x).sort()).toEqual([4, 5]);
});

// Snapshot writers send the unstamped JSON. Erasers compare the exact bytes
// returned by Redis, including the primary's timestamp.
function expectStoredSnapshot(raw, input) {
	const { ts } = JSON.parse(raw);
	expect(Number.isSafeInteger(ts)).toBe(true);
	expect(raw).toBe(input.slice(0, -1) + ',"ts":' + ts + '}');
	return ts;
}

it('fences mixed snapshot chunks against both current and legacy receipts', async () => {
	const client = createBackendClient({ keyPrefix: 'cursor-erase:' + randomUUID() + ':' }); clients.push(client);
	const hash = client.key('cursor:{receipts}');
	const now = Date.now();
	const value = JSON.stringify({ user: 'mover', activation: 3, data: { x: 4, ts: 42, nested: [[], { n: 1.2345678901234567 }] } });
	const rows = Array.from({ length: 130 }, (_, i) => ['field:' + i, value]).flat();
	await client.redis.hset(hash,
		ERASE_FIELD + 'field:0', JSON.stringify({ state: 'done', ts: String(now) }),
		ERASE_FIELD + 'field:127', JSON.stringify({ state: 'done', activation: '3', ts: String(now) }),
		ERASE_FIELD + 'field:128', JSON.stringify({ state: 'done', activation: '2', ts: String(now) }));
	const before = await client.redis.eval(READ_REDIS_NOW, 1, hash);
	expect(await client.redis.eval(SNAPSHOT_SCRIPT, 1, hash, ERASE_FIELD, 60, ...rows)).toBe(128);
	const after = await client.redis.eval(READ_REDIS_NOW, 1, hash);
	const stored = await client.redis.hmget(hash, 'field:0', 'field:1', 'field:127', 'field:128', 'field:129');
	expect(stored[0]).toBeNull();
	expect(stored[2]).toBeNull();
	const ts = expectStoredSnapshot(stored[1], value);
	expect(ts).toBeGreaterThanOrEqual(before);
	expect(ts).toBeLessThanOrEqual(after);
	expect(stored[3]).toBe(stored[1]);
	expect(stored[4]).toBe(stored[1]);
});

it('initializes erasure state without overlooking retained receipts', async () => {
	const client = createBackendClient({ keyPrefix: 'cursor-erase:' + randomUUID() + ':' }); clients.push(client);
	const hash = client.key('cursor:{receipts}'), state = hash + ':erase';
	const now = Date.now();
	const stale = JSON.stringify({ user: 'mover', activation: 1, data: { x: 1 } });
	const fresh = JSON.stringify({ user: 'mover', activation: 2, data: { x: 2 } });
	await client.redis.hset(hash, ERASE_FIELD + 'stale', JSON.stringify({ state: 'done', activation: '1', ts: String(now) }));
	expect(await client.redis.eval(SNAPSHOT_SCRIPT, 2, hash, state, ERASE_FIELD, 60, 'stale', stale, 'fresh', fresh)).toBe(1);
	const [blocked, stored] = await client.redis.hmget(hash, 'stale', 'fresh');
	expect(blocked).toBeNull();
	expectStoredSnapshot(stored, fresh);
	// Existing hashes use per-field receipt checks while the companion is missing.
	expect(await client.redis.get(state)).toBeNull();

});

it.each([null, '0', '1'])('retains existing snapshots and receipts after an upgrade (companion %s)', async state => {
	const client = createBackendClient({ keyPrefix: 'cursor-erase:' + randomUUID() + ':' }); clients.push(client);
	const hash = client.key('cursor:{board}'), companion = erasureStateKey(hash);
	const now = await client.redis.eval(READ_REDIS_NOW, 1, hash);
	const prior = JSON.stringify({ user: 'other', data: { x: 2 }, ts: now });
	const receipt = JSON.stringify({ state: 'done', activation: '1', ts: String(now) });
	await client.redis.hset(hash, 'other', prior, ERASE_FIELD + 'removed', receipt);
	if (state !== null) await client.redis.set(companion, state, 'EX', 60);
	const stale = JSON.stringify({ user: 'mover', activation: 1, data: { x: 1 } });
	const next = JSON.stringify({ user: 'mover', activation: 2, data: { x: 3 } });
	const keys = [hash, companion, hash + ':' + randomUUID().slice(0, 22)];
	const submit = async value => {
		const [, token, issued, nonce] = await client.redis.eval(PREPARE_SNAPSHOT, 3, ...keys, 60);
		expect(token).toBe('');
		return client.redis.eval(SNAPSHOT_SCRIPT, 1, hash, ERASE_FIELD + nonce + '.' + issued, 60, 'removed', value);
	};
	expect(await submit(stale)).toBe(0);
	const cursor = createCursor(client); trackers.push(cursor);
	expect(await cursor.list('board')).toEqual([{ key: 'other', user: 'other', data: { x: 2 } }]);
	expect(await submit(next)).toBe(1);
	expectStoredSnapshot(await client.redis.hget(hash, 'removed'), next);
	expect(await client.redis.hmget(hash, 'other', ERASE_FIELD + 'removed')).toEqual([prior, receipt]);
	expect(await client.redis.exists(keys[2])).toBe(0);
});

it.each(['no replacement', 'same user', 'different user'])('settles an interrupted removal from two workers with %s', async replacement => {
	const client = createBackendClient({ keyPrefix: 'cursor-erase:' + randomUUID() + ':' }); clients.push(client);
	const topic = 'receipt', field = 'fixture:1', key = client.key('cursor:{' + topic + '}');
	const user = 'fixture-user', subject = createHash('sha256').update(JSON.stringify([null, user])).digest('hex');
	const value = JSON.stringify({ user, data: { x: 1 }, activation: 1, ts: Date.now() });
	await client.redis.hset(key, field, value);
	// Simulate failure after HDEL on the real Lua engine. Earlier Redis writes survive.
	const interrupted = ERASE_SCRIPT.replace("redis.call('PUBLISH', ARGV[9], cjson.encode(frame))", "error('injected publish refusal')");
	expect(interrupted).not.toBe(ERASE_SCRIPT);
	await expect(client.redis.eval(interrupted, 1, key, field, ERASE_FIELD + field, subject,
		value, '', JSON.stringify(user), '0', 60, client.key('cursor:events'), '{}', randomUUID(), '1')
	).rejects.toThrow();
	expect(JSON.parse(await client.redis.hget(key, ERASE_FIELD + field))).toMatchObject({ state: 'deleted', activation: '1' });
	expect(await client.redis.hget(key, field)).toBeNull();
	const next = JSON.stringify({ user: replacement === 'same user' ? user : 'other', data: { x: 2 }, activation: 2, ts: Date.now() });
	if (replacement !== 'no replacement') await client.redis.hset(key, field, next);
	const make = () => { const tracker = createCursor(client); trackers.push(tracker); return tracker; };
	const results = await Promise.all([make().purgeUser(null, user), make().purgeUser(null, user)]);
	expect(results.sort()).toEqual(replacement === 'different user' ? [0, 0] : [0, 1]);
	expect(await client.redis.hget(key, field)).toBe(replacement === 'different user' ? next : null);
	if (replacement !== 'different user') {
		expect(JSON.parse(await client.redis.hget(key, ERASE_FIELD + field))).toMatchObject({
			state: 'done', activation: replacement === 'same user' ? '2' : '1'
		});
	}
	expect(await make().purgeUser(null, user)).toBe(0);
});

it.each([['a number', 42], ['id', { id: 42 }], ['userId', { userId: 42 }]])('erases a numeric user stored as %s', async (_name, user) => {
	const client = createBackendClient({ keyPrefix: 'cursor-number:' + randomUUID() + ':' }); clients.push(client);
	const tracker = createCursor(client, { binary: false, throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0, select: () => user }); trackers.push(tracker);
	const platform = mockPlatform(), ws = mockWs({ id: 42 });
	await tracker.attach(ws, 'room', platform);
	tracker.update(ws, 'room', { x: 1 }, platform);
	await waitFor(async () => (await tracker.list('room')).length === 1, 'stored cursor');
	expect((await tracker.list('room'))[0].user).toEqual(user);
	expect(await tracker.purgeUser(null, '420')).toBe(0);
	expect(await tracker.purgeUser(null, '42')).toBe(1);
	expect(await tracker.list('room')).toEqual([]);

	// The script compares a row that reached Redis after the scan itself.
	const hash = client.key('cursor:{late}');
	await client.redis.hset(hash, 'field', JSON.stringify({ user, data: { x: 1 }, activation: 1, ts: Date.now() }));
	const erase = userId => client.redis.eval(ERASE_SCRIPT, 1, hash, 'field', ERASE_FIELD + 'field', 'subject', '', '',
		JSON.stringify(userId), '1', 60, client.key('cursor:events'), '{}', randomUUID(), '1');
	expect(await erase('420')).toBe(0);
	expect(await erase('42')).toEqual([1, '1']);
});
