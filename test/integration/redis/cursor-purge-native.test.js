import { afterEach, expect, it } from 'vitest';
import { createHash, randomUUID } from 'node:crypto';
import { ERASE_FIELD, ERASE_SCRIPT, SNAPSHOT_SCRIPT, erasureStateKey } from '../../../src/redis/cursor/erase.js';
import { WebSocket } from 'ws';
import { READ_REDIS_NOW } from '../../../src/shared/scripts.js';
import { createTestServer } from 'svelte-adapter-uws/testing';
import { createBackendClient, resetBackendKeys } from '../helpers/backend.js';
import { createCursor } from '../../../src/redis/cursor.js';
import { mockPlatform } from '../../helpers/mock-platform.js';
import { mockWs } from '../../helpers/mock-ws.js';
import { ONE_KEY_ERASE_SCRIPT } from '../../fixtures/cursor-one-key-erase.js';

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

it('removes an erased cursor from real local and remote WebSocket observers', async () => {
	const id = randomUUID(), topic = 'erase-' + id, prefix = 'cursor-erase:' + id + ':';
	const localClient = createBackendClient({ keyPrefix: prefix }), peerClient = createBackendClient({ keyPrefix: prefix }); clients.push(localClient, peerClient);
	const make = client => { const t = createCursor(client, { binary: false, throttle: 0, topicThrottle: 16, snapshotIntervalMs: 0 }); trackers.push(t); return t; };
	const local = make(localClient), peer = make(peerClient);
	const a = await cursorServer(local, topic), b = await cursorServer(peer, topic);
	const observer = await connect(a, 'observer'), remote = await connect(b, 'remote'), victim = await connect(a, 'erased');
	await Promise.all([subscribe(observer, topic), subscribe(remote, topic), subscribe(victim, topic)]);
	const nativeVictim = [...a.wsConnections].find(ws => ws.getUserData().id === 'erased');
	local.update(nativeVictim, topic, { x: 10 }, a.platform);
	const key = await (async () => { let key; await waitFor(async () => { key = (await local.list(topic)).find(entry => entry.user.id === 'erased')?.key; return !!key; }, 'persisted cursor'); return key; })();
	const moved = client => client.frames.some(frame => frame.topic === '__cursor:' + topic && ((frame.event === 'update' && frame.data.key === key) || (frame.event === 'bulk' && frame.data.some(entry => entry.key === key))));
	await waitFor(() => moved(observer) && moved(remote), 'local and peer cursor delivery');
	expect(await local.purgeUser(null, 'erased')).toBe(1);
	const removed = client => client.frames.filter(frame => frame.topic === '__cursor:' + topic && frame.event === 'remove' && frame.data.key === key);
	await waitFor(() => removed(observer).length && removed(remote).length, 'erasure on both native observers');
	expect(removed(observer)).toHaveLength(1); expect(removed(remote)).toHaveLength(1);
	expect(await localClient.redis.hget(localClient.key('cursor:{' + topic + '}'), key)).toBeNull();
	expect(await localClient.redis.get(erasureStateKey(localClient.key('cursor:{' + topic + '}')))).toBe('1');
});

it('keeps peer movement withdrawn through erasure until a fresh join', async () => {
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
	await waitFor(() => origin.client.redis.hget(hash, key), 'stored movement');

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

it('keeps the cursor erased when a submitted snapshot arrives after a peer purge', async () => {
	const prefix = 'cursor-erase:' + randomUUID() + ':';
	const originClient = createBackendClient({ keyPrefix: prefix }), peerClient = createBackendClient({ keyPrefix: prefix });
	clients.push(originClient, peerClient);
	const options = { binary: false, throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0 };
	const origin = createCursor(originClient, options), peer = createCursor(peerClient, options);
	trackers.push(origin, peer);
	const p = mockPlatform(), q = mockPlatform(), mover = mockWs({ id: 'mover' });
	const topic = 'board', hash = originClient.key('cursor:{board}');
	await origin.attach(mover, topic, p);
	await peer.attach(mockWs({ id: 'observer' }), topic, q);
	origin.update(mover, topic, { x: 1 }, p);
	const key = p.sent.find(frame => frame.event === 'you').data.key;
	await waitFor(async () => await originClient.redis.hget(hash, key), 'first stored snapshot');
	const digest = createHash('sha1').update(SNAPSHOT_SCRIPT).digest('hex');
	const proceed = Promise.withResolvers(), written = Promise.withResolvers();
	const sendCommand = originClient.redis.sendCommand.bind(originClient.redis);
	let held = false;
	originClient.redis.sendCommand = (command, ...args) => {
		if (held || command.name !== 'evalsha' || String(command.args[0]) !== digest) return sendCommand(command, ...args);
		held = true;
		return proceed.promise.then(() => sendCommand(command, ...args)).then(value => {
			written.resolve(value);
			return value;
		}, error => {
			written.reject(error);
			throw error;
		});
	};
	try {
		origin.update(mover, topic, { x: 2 }, p);
		await waitFor(() => held, 'submitted snapshot');
		expect(await peer.purgeUser(null, 'mover')).toBe(1);
		proceed.resolve();
		expect(await written.promise).toBe(0);
		expect(await originClient.redis.hget(hash, key)).toBeNull();
		expect(await peer.list(topic)).toEqual([]);
	} finally {
		proceed.resolve();
		originClient.redis.sendCommand = sendCommand;
	}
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

	const quietHash = client.key('cursor:{quiet}'), quietState = quietHash + ':erase';
	expect(await client.redis.eval(SNAPSHOT_SCRIPT, 2, quietHash, quietState, ERASE_FIELD, 60, 'fresh', fresh)).toBe(1);
	expect(await client.redis.get(quietState)).toBe('0');
	expect(await client.redis.ttl(quietState)).toBeGreaterThan(0);

	await client.redis.del(quietState);
	await client.redis.hset(quietHash, ERASE_FIELD + 'fresh', JSON.stringify({ state: 'done', activation: '2', ts: String(now) }));
	await client.redis.hdel(quietHash, 'fresh');
	expect(await client.redis.eval(SNAPSHOT_SCRIPT, 2, quietHash, quietState, ERASE_FIELD, 60, 'fresh', fresh)).toBe(0);
	expect(await client.redis.hget(quietHash, 'fresh')).toBeNull();
	expect(await client.redis.get(quietState)).toBeNull();
});

it('pins the stopped-writer boundary for one-key erasure scripts', async () => {
	const client = createBackendClient({ keyPrefix: 'cursor-erase:' + randomUUID() + ':' }); clients.push(client);
	const hash = client.key('cursor:{deployment}'), state = erasureStateKey(hash);
	const now = Date.now(), user = 'mover';
	const value = JSON.stringify({ user, activation: 1, data: { x: 1 } });
	const other = JSON.stringify({ user: 'other', activation: 1, data: { x: 2 } });
	expect(await client.redis.eval(SNAPSHOT_SCRIPT, 2, hash, state, ERASE_FIELD, 60, 'stale', value, 'other', other)).toBe(2);
	const [observed, untouched] = await client.redis.hmget(hash, 'stale', 'other');
	expectStoredSnapshot(observed, value);
	expectStoredSnapshot(untouched, other);
	expect(await client.redis.get(state)).toBe('0');

	// A one-key writer cannot maintain companion state it does not know. The
	// deployment procedure keeps it stopped while two-key snapshots run.
	const subject = createHash('sha256').update(JSON.stringify([null, user])).digest('hex');
	const reply = await client.redis.eval(ONE_KEY_ERASE_SCRIPT, 1, hash, 'stale', ERASE_FIELD + 'stale', subject,
		observed, '', user, '0', String(now), 60, client.key('cursor:events'), '{}', randomUUID(), '1');
	expect(Number(reply[0])).toBe(1);
	expect(await client.redis.get(state)).toBe('0');
	expect(await client.redis.hget(hash, 'stale')).toBeNull();
	expect(await client.redis.hget(hash, 'other')).toBe(untouched);

	expect(await client.redis.eval(SNAPSHOT_SCRIPT, 2, hash, state, ERASE_FIELD, 60, 'stale', value)).toBe(1);
	expectStoredSnapshot(await client.redis.hget(hash, 'stale'), value);
});

it('rediscovers a rollback receipt after the required companion cleanup', async () => {
	const client = createBackendClient({ keyPrefix: 'cursor-erase:' + randomUUID() + ':' }); clients.push(client);
	const hash = client.key('cursor:{reupgrade}'), state = erasureStateKey(hash);
	const now = Date.now(), user = 'mover';
	const value = JSON.stringify({ user, activation: 1, data: { x: 1 } });
	const other = JSON.stringify({ user: 'other', activation: 1, data: { x: 2 } });
	expect(await client.redis.eval(SNAPSHOT_SCRIPT, 2, hash, state, ERASE_FIELD, 60, 'stale', value, 'other', other)).toBe(2);
	const [observed, untouched] = await client.redis.hmget(hash, 'stale', 'other');
	expectStoredSnapshot(observed, value);
	expectStoredSnapshot(untouched, other);
	expect(await client.redis.get(state)).toBe('0');

	const subject = createHash('sha256').update(JSON.stringify([null, user])).digest('hex');
	const reply = await client.redis.eval(ONE_KEY_ERASE_SCRIPT, 1, hash, 'stale', ERASE_FIELD + 'stale', subject,
		observed, '', user, '0', String(now), 60, client.key('cursor:events'), '{}', randomUUID(), '1');
	expect(Number(reply[0])).toBe(1);
	expect(await client.redis.hget(hash, 'stale')).toBeNull();
	expect(await client.redis.hget(hash, 'other')).toBe(untouched);
	expect(await client.redis.get(state)).toBe('0');
	expect(await client.redis.pttl(state)).toBeGreaterThan(0);

	// Stop the one-key writers, remove every companion, and only then restart
	// two-key snapshots. Initialization sees the retained rollback receipt.
	expect(await client.redis.del(state)).toBe(1);
	expect(await client.redis.eval(SNAPSHOT_SCRIPT, 2, hash, state, ERASE_FIELD, 60, 'stale', value)).toBe(0);
	expect(await client.redis.hget(hash, 'stale')).toBeNull();
	expect(await client.redis.hget(hash, 'other')).toBe(untouched);
	expect(await client.redis.get(state)).toBeNull();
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
		value, '', user, '0', 60, client.key('cursor:events'), '{}', randomUUID(), '1')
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
