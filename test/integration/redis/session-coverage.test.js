import { beforeAll, beforeEach, afterAll, it, expect } from 'vitest';
import { createBackendClient, resetBackendKeys } from '../helpers/backend.js';
import { createDistributedSession } from '../../../src/redis/session.js';
import { isCluster } from '../../../src/shared/cluster.js';
import { countRedisIO } from '../../helpers/redis-io-counter.js';

let client;
beforeAll(async () => {
	client = createBackendClient({ keyPrefix: 'inttest-session-coverage:' });
	await client.redis.ping();
});
beforeEach(async () => { await resetBackendKeys(client); });
afterAll(async () => { await client.quit(); });
const key = () => client.key('sess:identity:v1:legacy-active');
const value = '{"legacyActive":true}';

// Exercise the compatibility branch on every backend, including modern servers,
// for a role without scripting permission: GT and scripts are refused as such a
// server and role refuse them. All WATCH, PTTL and MULTI/EXEC commands still
// execute against the real server.
function legacyConnections(onOpen = () => {}, target = client, refusal = "NOPERM User has no permissions to run the 'evalsha' command") {
	const pexpire = target.redis.pexpire;
	target.redis.pexpire = function (...args) {
		if (args[2] === 'GT') return Promise.reject(new Error("ERR wrong number of arguments for 'pexpire' command"));
		return pexpire.apply(this, args);
	};
	const send = target.redis.sendCommand;
	let scriptDenials = 0;
	target.redis.sendCommand = function (command, ...rest) {
		if (/^eval/i.test(String(command?.name))) {
			scriptDenials++;
			return Promise.reject(new Error(refusal));
		}
		return send.call(this, command, ...rest);
	};
	const connections = [];
	const owners = isCluster(target.redis) ? target.redis.nodes('master') : [target];
	const originals = owners.map(owner => owner.duplicate);
	owners.forEach((owner, i) => {
		owner.duplicate = function (...args) {
			const connection = originals[i].apply(this, args);
			connections.push(connection);
			onOpen(connection);
			return connection;
		};
	});
	return {
		connections,
		get scriptDenials() { return scriptDenials; },
		restore() {
			target.redis.pexpire = pexpire;
			target.redis.sendCommand = send;
			owners.forEach((owner, i) => { owner.duplicate = originals[i]; });
		}
	};
}

it('uses one bounded cold transaction and no renewal commands for covered writes', async () => {
	await client.redis.set(key(), value, 'PX', 1_000);
	const opened = legacyConnections();
	const meter = countRedisIO(client);
	const store = createDistributedSession(meter.client, { ttlMs: 4_000 });
	try {
		await Promise.all(Array.from({ length: 80 }, (_, i) => store.set('first-' + i, { i })));
		const commands = meter.commands();
		expect(commands.filter(name => name === 'watch')).toHaveLength(1);
		expect(commands.filter(name => name === 'pttl')).toHaveLength(1);
		expect(commands.filter(name => name === 'multi')).toHaveLength(1);
		// One store tries its script once, then keeps to the watched path.
		expect(opened.scriptDenials).toBe(1);
		expect(opened.connections).toHaveLength(1);
		await expect.poll(() => opened.connections[0].status).toBe('end');
		expect(await client.redis.pttl(key())).toBeGreaterThan(5_000);
		meter.reset();
		await Promise.all(Array.from({ length: 80 }, (_, i) => store.set('next-' + i, { i })));
		expect(meter.commands()).toEqual(Array(80).fill('set'));
		expect(opened.connections).toHaveLength(1);
	} finally { opened.restore(); }
});

it('never shortens coverage across concurrent short and long stores', async () => {
	await client.redis.set(key(), value, 'PX', 100);
	const opened = legacyConnections();
	try {
		const stores = [200, 4_000, 250, 3_000, 400, 5_000].map(ttlMs => createDistributedSession(client, { ttlMs }));
		await Promise.all(stores.map((store, i) => store.set('owner-' + i, { i })));
		expect(await client.redis.pttl(key())).toBeGreaterThan(6_500);
		await expect.poll(() => opened.connections.every(connection => connection.status === 'end')).toBe(true);
	} finally { opened.restore(); }
});

it('rechecks a longer renewal committed between PTTL and EXEC', async () => {
	await client.redis.set(key(), value, 'PX', 1_000);
	let reads = 0;
	const opened = legacyConnections(connection => {
		const pttl = connection.pttl;
		connection.pttl = async function (...args) {
			const left = await pttl.apply(this, args);
			if (++reads === 1) await client.redis.pexpire(key(), 8_000);
			return left;
		};
	});
	try {
		await createDistributedSession(client, { ttlMs: 2_000 }).set('short', { v: 1 });
		expect(reads).toBe(2);
		expect(await client.redis.pttl(key())).toBeGreaterThan(7_000);
	} finally { opened.restore(); }
});

it('recreates coverage if the watched key disappears before EXEC', async () => {
	await client.redis.set(key(), value, 'PX', 1_000);
	let reads = 0;
	const opened = legacyConnections(connection => {
		const pttl = connection.pttl;
		connection.pttl = async function (...args) {
			const left = await pttl.apply(this, args);
			if (++reads === 1) await client.redis.del(key());
			return left;
		};
	});
	try {
		await createDistributedSession(client, { ttlMs: 4_000 }).set('covered', { v: 1 });
		expect(reads).toBe(2);
		expect(await client.redis.pttl(key())).toBeGreaterThan(5_000);
	} finally { opened.restore(); }
});

it('bounds contention and refuses the uncovered session write', async () => {
	await client.redis.set(key(), value, 'PX', 1_000);
	let reads = 0;
	const opened = legacyConnections(connection => {
		const pttl = connection.pttl;
		connection.pttl = async function (...args) {
			const left = await pttl.apply(this, args);
			reads++;
			await client.redis.set(key(), value, 'PX', 1_000);
			return left;
		};
	});
	try {
		await expect(createDistributedSession(client, { ttlMs: 4_000 }).set('blocked', { v: 1 })).rejects.toThrow('coverage renewal contention');
		expect(reads).toBe(8);
		expect(await client.redis.get(client.key('sess:blocked'))).toBeNull();
		await expect.poll(() => opened.connections[0].status).toBe('end');
	} finally { opened.restore(); }
});

it('does not reconnect or replay EXEC after the watched connection closes', async () => {
	await client.redis.set(key(), value, 'PX', 1_000);
	const opened = legacyConnections(connection => {
		const pttl = connection.pttl;
		connection.pttl = async function (...args) {
			const left = await pttl.apply(this, args);
			connection.disconnect();
			return left;
		};
	});
	try {
		await expect(createDistributedSession(client, { ttlMs: 4_000 }).set('blocked', { v: 1 })).rejects.toThrow();
		expect(await client.redis.get(client.key('sess:blocked'))).toBeNull();
		await expect.poll(() => opened.connections[0].status).toBe('end');
		expect(opened.connections).toHaveLength(1);
	} finally { opened.restore(); }
});


it('renews the exact prefixed coverage key on the pinned connection', async () => {
	const target = createBackendClient({ keyPrefix: '{inttest-coverage-prefix}:', options: { keyPrefix: 'wire:' } });
	const coverage = target.key('sess:identity:v1:legacy-active');
	const raw = 'wire:' + coverage;
	await target.redis.set(coverage, value, 'PX', 1_000);
	const opened = legacyConnections(() => {}, target);
	try {
		await createDistributedSession(target, { ttlMs: 4_000 }).set('covered', { v: 1 });
		expect(await client.redis.pttl(raw)).toBeGreaterThan(5_000);
		expect(await client.redis.exists(coverage)).toBe(0);
		expect(await client.redis.get('wire:' + target.key('sess:covered'))).not.toBeNull();
	} finally {
		opened.restore();
		await target.redis.del(coverage);
		await target.redis.del(target.key('sess:covered'));
		await target.quit();
	}
});

it.each([
	['denied', undefined],
	['renamed away', "ERR unknown command 'evalsha', with args beginning with: "]
])('merges on close with scripts %s and never brings a session back', async (_, refusal) => {
	const opened = legacyConnections(undefined, client, refusal);
	const sessions = createDistributedSession(client, { identify: (ctx) => ctx.token, ttlMs: 30_000 });
	const { upgrade, close } = sessions.withHooks();
	const open = async (token) => {
		const userData = await upgrade({ token });
		return { getUserData: () => userData };
	};
	try {
		const token = await sessions.create({ base: true });
		const a = await open(token), b = await open(token), c = await open(token);
		sessions.of(a).cart = ['item'];
		sessions.of(b).theme = 'dark';
		await close(a, {});
		await close(b, {});
		expect(sessions.of(await open(token))).toEqual({ base: true, cart: ['item'], theme: 'dark' });
		expect(opened.scriptDenials).toBeGreaterThan(0);

		sessions.of(c).late = true;
		const get = client.redis.get;
		client.redis.get = async function (...args) {
			const raw = await get.apply(this, args);
			await sessions.delete(token);
			return raw;
		};
		try { await close(c, {}); } finally { client.redis.get = get; }
		expect(await client.redis.exists(client.key('sess:' + token))).toBe(0);
	} finally { opened.restore(); }
});
