// What single operations may cost, as numbers that a slower form would break.
//
// BENCH_REDIS_URL=redis://127.0.0.1:26379 node --expose-gc bench/redis-paths.mjs [pattern]
//
// Use a Redis of its own. Ends with an error when a row is over its limit. The
// counts are the same on every machine. The times have limits that only another
// order of magnitude reaches.

import { execFile } from 'node:child_process';
import { existsSync, readFileSync, statSync } from 'node:fs';
import { constants, performance, PerformanceObserver } from 'node:perf_hooks';
import { promisify } from 'node:util';
import { setTimeout as sleep } from 'node:timers/promises';
import { createCursor } from '../src/redis/cursor.js';
import { createGroup } from '../src/redis/groups.js';
import { createRedisClient } from '../src/redis/index.js';
import { createPresence } from '../src/redis/presence.js';
import { createConnectionRegistry } from '../src/redis/registry.js';
import { createDistributedSession } from '../src/redis/session.js';
import { resetRuntimeEnv, setRuntimeEnv } from '../src/shared/runtime.js';
import { mockPlatform } from '../test/helpers/mock-platform.js';
import { mockWs } from '../test/helpers/mock-ws.js';

const url = process.env.BENCH_REDIS_URL ?? process.env.INTEGRATION_REDIS_URL;
if (!url) throw new Error('Set BENCH_REDIS_URL to an isolated Redis');
const wanted = new RegExp(process.argv[2] ?? '.');

/** @type {Array<{ name: string, limit: number, measure: () => Promise<number> }>} */
const rows = [];
/** The rows so far, so that each has keys of its own. */
let measured = 0;
const row = (name, limit, measure) => { rows.push({ name, limit, measure }); };

async function withClient(work, options) {
	const client = createRedisClient({ url, keyPrefix: 'bench:' + process.pid + ':' + measured + ':', autoShutdown: false, options });
	try {
		await client.redis.ping();
		return await work(client);
	} finally { await client.quit(); }
}

/** How many timers `work` sets. */
async function timersSetBy(work) {
	const native = globalThis.setTimeout;
	let count = 0;
	globalThis.setTimeout = function () { count++; return native.apply(this, arguments); };
	try { await work(); } finally { globalThis.setTimeout = native; }
	return count;
}

/** What `work` sends to Redis, and how often it waits for an answer before it goes on. */
async function traffic({ redis }, work) {
	const send = redis.sendCommand;
	const seen = { commands: 0, trips: 0, writes: 0 };
	let open = 0;
	const { _write, _writev } = redis.stream;
	redis.stream._write = function (...args) { seen.writes++; return _write.apply(this, args); };
	redis.stream._writev = function (...args) { seen.writes++; return _writev.apply(this, args); };
	redis.sendCommand = function (command, stream) {
		// The EXPIRE inside a pipeline is a command too, and no trip of its own.
		seen.commands++;
		if (open++ === 0) seen.trips++;
		const done = () => { open--; };
		command.promise.then(done, done);
		return send.call(this, command, stream);
	};
	try { await work(); } finally {
		redis.sendCommand = send;
		Object.assign(redis.stream, { _write, _writev });
	}
	return seen;
}

async function until(check) {
	for (let i = 0; i < 400; i++) { if (await check()) return; await sleep(5); }
	throw new Error('The state for the measurement did not come about');
}

async function inBursts(redis, bursts, size) {
	for (let i = 0; i < bursts; i++) {
		const all = [];
		for (let j = 0; j < size; j++) all.push(redis.get('bench:none'));
		await Promise.all(all);
	}
}

row('client: timers for one command that is alone in flight', 0.1, () => withClient(async ({ redis }) =>
	await timersSetBy(async () => { for (let i = 0; i < 100; i++) await redis.ping(); }) / 100));

row('client: writes for 100 commands at once', 3, () => withClient(async ({ redis }) => {
	let writes = 0;
	for (const name of ['_write', '_writev']) {
		const write = redis.stream[name];
		redis.stream[name] = function (...args) { writes++; return write.apply(this, args); };
	}
	await inBursts(redis, 1, 100);
	return writes;
}));

// Answered commands that something still holds are copied by every collection
// of the young generation, one after the other, and the process stands still.
row('client: pauses for garbage collection for 1,000 times 100 commands at once, ms', 30, () => withClient(async ({ redis }) => {
	await inBursts(redis, 500, 100);
	globalThis.gc?.();
	await sleep(20);
	let paused = 0;
	const observer = new PerformanceObserver((list) => {
		for (const { detail, duration } of list.getEntries()) if (detail.kind === constants.NODE_PERFORMANCE_GC_MINOR) paused += duration;
	});
	observer.observe({ entryTypes: ['gc'] });
	await inBursts(redis, 1000, 100);
	await sleep(20);
	observer.disconnect();
	return paused;
}));

const cursorRoom = (of) => () => withClient(async (writer) => withClient(async (reader) => {
	const options = { throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0 };
	const origin = createCursor(writer, options), watching = createCursor(reader, options), platform = mockPlatform();
	try {
		for (let i = 0; i < 10; i++) {
			const ws = mockWs({ id: 'user-' + i });
			await origin.attach(ws, 'room', platform);
			origin.update(ws, 'room', { x: i }, platform);
		}
		await until(async () => (await watching.list('room')).length === 10);
		return (await traffic(reader, () => watching.list('room')))[of];
	} finally { origin.destroy(); watching.destroy(); }
}));
row('cursor: commands for the positions of a room', 2, cursorRoom('commands'));
row('cursor: round trips for the positions of a room', 1, cursorRoom('trips'));
row('cursor: writes for the positions of a room', 1, cursorRoom('writes'));

const joinRoom = (of) => () => withClient(async (client) => {
	const presence = createPresence(client, { key: 'id', select: ({ id }) => ({ id }) }), platform = mockPlatform();
	try {
		await presence.join(mockWs({ id: 'first' }), 'room', platform);
		return (await traffic(client, () => presence.join(mockWs({ id: 'second' }), 'room', platform)))[of];
	} finally { presence.destroy(); }
});
row('presence: commands for a join', 3, joinRoom('commands'));
row('presence: round trips for a join', 2, joinRoom('trips'));
row('presence: writes for a join', 2, joinRoom('writes'));

const readSession = (token) => () => withClient(async (client) => {
	const store = createDistributedSession(client, { ttl: 600_000 });
	await store.set('known', { id: 1 });
	await store.get('known');
	return (await traffic(client, () => store.get(token))).commands;
});
row('session: commands for a read', 1, readSession('known'));
row('session: commands for an unknown token', 1, readSession('unknown'));

const joinGroup = (of) => () => withClient(async (client) => {
	const group = createGroup(client, 'room'), platform = mockPlatform();
	try {
		await group.join(mockWs({ id: 'first' }), platform);
		return (await traffic(client, () => group.join(mockWs({ id: 'second' }), platform)))[of];
	} finally { group.destroy(); }
});
row('group: commands for a join', 4, joinGroup('commands'));
row('group: round trips for a join', 2, joinGroup('trips'));
row('group: writes for a join', 2, joinGroup('writes'));

const connection = (of, hook) => () => withClient(async (client) => {
	const registry = createConnectionRegistry(client, { identify: (ws) => ws.getUserData().id, attributes: () => ({ team: 'a' }) }), platform = mockPlatform();
	const open = (id) => registry.hooks.open(mockWs({ id, sessionId: 'session-' + id }), { platform });
	try {
		await open('first');
		// Waits until the registry has read what was there before.
		await registry.sendTo({ team: 'none' }, 'room', 'event');
		if (hook === 'open') return (await traffic(client, () => open('second')))[of];
		const ws = mockWs({ id: 'second', sessionId: 'session-second' });
		await registry.hooks.open(ws, { platform });
		return (await traffic(client, () => registry.hooks.close(ws, { platform })))[of];
	} finally { await registry.destroy(); }
});
row('registry: commands for a connection that opens', 1, connection('commands', 'open'));
row('registry: round trips for a connection that opens', 1, connection('trips', 'open'));
row('registry: commands for a connection that closes', 1, connection('commands', 'close'));
row('registry: round trips for a connection that closes', 1, connection('trips', 'close'));

const beat = () => withClient(async (client) => {
	const ticks = [];
	setRuntimeEnv({ timers: { setInterval(run) { ticks.push(run); return { unref() {} }; }, clearInterval() {} } });
	const registry = createConnectionRegistry(client, { identify: (ws) => ws.getUserData().id }), platform = mockPlatform();
	try {
		await Promise.all(Array.from({ length: 128 }, (_, i) => registry.hooks.open(mockWs({ id: 'u' + i, sessionId: 's' + i }), { platform })));
		return (await traffic(client, async () => { for (const run of ticks) run(); await client.redis.ping(); await client.redis.ping(); })).commands - 2;
	} finally { await registry.destroy(); resetRuntimeEnv(); }
});
row('registry: commands for a heartbeat with 128 connections', 2, beat);

/**
 * Kilobytes that Node parses to load an entry: the source of each module of
 * this package, and for each of them the exports and imports of the
 * package.json above it, which Node reads again for every file.
 */
async function parsedFor(entry) {
	const script = `import { registerHooks } from 'node:module';
		const seen = [];
		registerHooks({ load(url, context, next) { seen.push(url); return next(url, context); } });
		await import(${JSON.stringify(new URL('../src/' + entry, import.meta.url).href)});
		console.log(JSON.stringify(seen)); process.exit(0);`;
	const { stdout } = await promisify(execFile)(process.execPath, ['--input-type=module', '-e', script], { maxBuffer: 1e8 });
	const source = new URL('../src/', import.meta.url).href;
	let bytes = 0;
	for (const url of JSON.parse(stdout.trim().split('\n').at(-1))) {
		if (!url.startsWith(source)) continue;
		bytes += statSync(new URL(url)).size;
		let scope = new URL('package.json', url);
		while (!existsSync(scope)) scope = new URL('../package.json', scope);
		const { exports, imports } = JSON.parse(readFileSync(scope, 'utf8'));
		bytes += JSON.stringify([exports, imports]).length;
	}
	return bytes / 1024;
}
row('loading: KB to parse for breaker', 380, () => parsedFor('shared/breaker.js'));
row('loading: KB to parse for redis/pubsub', 780, () => parsedFor('redis/pubsub.js'));

let over = 0;
for (const { name, limit, measure } of rows) {
	if (!wanted.test(name)) continue;
	measured++;
	const begun = performance.now(), value = await measure();
	if (!(value <= limit)) over++;
	console.log(`${value <= limit ? 'ok  ' : 'OVER'} ${String(Number(value.toFixed(2))).padStart(8)}  limit ${String(limit).padEnd(6)} ${name} (${Math.round(performance.now() - begun)} ms)`);
}
if (over) console.log(`${over} of ${rows.length} rows are over their limit.`);
process.exit(over ? 1 : 0);
