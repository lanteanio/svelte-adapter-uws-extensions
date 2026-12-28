import { once } from 'node:events';
import { afterAll, beforeAll, expect, it, vi } from 'vitest';
import { createBackendClient, isClusterBackend, resetBackendKeys } from '../helpers/backend.js';
import { hashFieldTtl } from '../helpers/capabilities.js';
import { ACTIVE_FIELD, generationKey } from '../../../src/redis/cursor/erase.js';
import { createPresence } from '../../../src/redis/presence.js';
import { createCursor } from '../../../src/redis/cursor.js';
import { createRateLimit, createCompositeRateLimit } from '../../../src/redis/ratelimit.js';
import { createForgetStore } from '../../../src/shared/forget-store.js';
import { mockWs } from '../../helpers/mock-ws.js';
import { mockPlatform } from '../../helpers/mock-platform.js';

const root = 'int-scan-literal:';
const driver = root + 'db[1]?\\*:';
const app = 'tenant*:';
let client, raw;
beforeAll(async () => {
	raw = createBackendClient({ keyPrefix: root });
	client = createBackendClient({ keyPrefix: app, options: { keyPrefix: driver } });
	await resetBackendKeys(raw);
});
afterAll(async () => {
	try { await resetBackendKeys(raw); }
	finally { await Promise.all([client.quit(), raw.quit()]); }
});

// A standalone connection can be closed while its next reconnect is pending.
if (!isClusterBackend()) {
	async function reconnect(redis) {
		const closed = once(redis, 'close');
		redis.disconnect(true);
		await closed;
		expect(redis.status).toBe('reconnecting');
	}

	it('clears only the requested keys on the first reset during a reconnect', async () => {
		const owner = createBackendClient({ keyPrefix: raw.key('reset:'), options: { retryStrategy: () => 400 } });
		const stale = owner.key('stale'), keep = owner.key('keep');
		try {
			await owner.redis.mset(stale, 'old', keep, 'other');
			await reconnect(owner.redis);
			await resetBackendKeys(owner, stale);
			expect(await raw.redis.mget(stale, keep)).toEqual([null, 'other']);
			await resetBackendKeys(owner);
			expect(await raw.redis.get(keep)).toBeNull();
		} finally { await owner.quit(); }
	});

	it('surfaces the connection error when Redis stays unavailable throughout reset', async () => {
		const owner = createBackendClient({ keyPrefix: raw.key('away:'), options: { retryStrategy: () => 60000 } });
		const key = owner.key('pending');
		try {
			await owner.redis.set(key, 'old');
			await reconnect(owner.redis);
			await expect(resetBackendKeys(owner)).rejects.toMatchObject({
				code: 'CONNECTION_FAILED', message: 'redis: connection closed'
			});
			expect(await raw.redis.get(key)).toBe('old');
		} finally { await owner.quit(); }
	});
}

it.each([
	['v2:ratelimit:2/1000/0:entry', () => createRateLimit(client, { points: 2, interval: 1000 })],
	['v1:ratelimitc:{t:}:ip:2/1000/0\0entry', () => createCompositeRateLimit(client, { dimensions: {
		ip: { points: 2, interval: 1000, keyBy: 'ip' },
		socket: { points: 1, interval: 1000, keyBy: 'connection' }
	} })],
	['presence:entry', () => createPresence(client)],
	['cursor:entry', () => createCursor(client)]
])('clears only the literal application and driver namespace for %s', async (key, create) => {
	const instance = create();
	try {
		await client.redis.set(client.key(key), 'mine');
		await raw.redis.set(driver + 'tenantX:' + key, 'sibling');
		await instance.clear();
		expect(await client.redis.get(client.key(key))).toBeNull();
		expect(await raw.redis.get(driver + 'tenantX:' + key)).toBe('sibling');
	} finally { await instance.destroy?.(); }
});

it.runIf(hashFieldTtl)('discovers and erases presence rows through both prefixes', async () => {
	const tracker = createPresence(client);
	try {
		await tracker.join(mockWs({ id: 'alice' }), 'room', mockPlatform());
		// A partial deletion can leave only the public hash behind.
		await client.redis.del(client.key('presence:user:{room}:alice'));
		await client.redis.hdel(client.key('presence:pending:{room}'), 'alice');
		expect(await tracker.list('room')).toEqual([{ id: 'alice' }]);
		expect(await tracker.purgeUser(null, 'alice')).toBe(1);
		expect(await tracker.list('room')).toEqual([]);
	} finally { tracker.destroy(); }
});

it.runIf(hashFieldTtl)('keeps only an expiring receipt through which another worker retries a failed leave', async () => {
	const options = isClusterBackend() ? { keyPrefix: driver, scaleReads: 'slave' } : { keyPrefix: driver };
	// Dedicated client so evalCached has not already defined the erasure script
	// on it from an earlier test in this file.
	const issuer = createBackendClient({ keyPrefix: app, options: { keyPrefix: driver } });
	const worker = createBackendClient({ keyPrefix: app, options });
	const original = createPresence(issuer), retry = createPresence(worker);
	const pending = issuer.key('presence:pending:{withdraw}'), roster = issuer.key('presence:topic:{withdraw}');
	// Refuse the announcement the way an ACL does, where only that command of
	// the erasure script answers with an error.
	const define = issuer.redis.defineCommand.bind(issuer.redis);
	const refused = vi.spyOn(issuer.redis, 'defineCommand').mockImplementation((name, { lua }) =>
		define(name, { lua: lua.replace("try('PUBLISH'", "try('REFUSED'") }));
	const heard = [];
	const listener = issuer.duplicate();
	listener.on('message', (_, raw) => heard.push(JSON.parse(raw)));
	try {
		await listener.subscribe(issuer.key('presence:events:withdraw'));
		await issuer.redis.hset(roster, 'survivor', JSON.stringify({ id: 'survivor' }));
		await expect(original.purgeUser(null, 'survivor')).rejects.toMatchObject({ code: 'ERASURE_INCOMPLETE', removed: 1 });
		expect(await issuer.redis.hget(roster, 'survivor')).toBeNull();
		const fields = await issuer.redis.hgetall(pending);
		// The topic's leave watermark stays beside the receipt and names nobody.
		const { '__conn:left': watermark, ...receipt } = fields;
		expect(Object.values(receipt)).toEqual([watermark]);
		expect(JSON.stringify(fields)).not.toContain('survivor');
		const ttls = await issuer.redis.hpttl(pending, 'FIELDS', 2, ...Object.keys(fields));
		expect(Math.min(...ttls)).toBeGreaterThan(0);
		expect(heard).toEqual([]);
		expect(await retry.purgeUser(null, 'survivor')).toBe(0);
		await expect.poll(() => heard).toEqual([expect.objectContaining({
			event: 'leave', payload: { key: 'survivor', data: null, erased: Number(watermark) }
		})]);
		// The receipt outlives the announcement, for workers that missed it.
		expect(await issuer.redis.hgetall(pending)).toEqual(fields);
	} finally {
		refused.mockRestore();
		await listener.quit();
		original.destroy();
		retry.destroy();
		await Promise.all([issuer.quit(), worker.quit()]);
	}
});

it('discovers a persisted cursor without local movement', async () => {
	const tracker = createCursor(client);
	try {
		const key = client.key('cursor:{room}');
		await client.redis.hset(key, 'key', JSON.stringify({ user: 'alice', data: { x: 1 }, ts: Date.now() }));
		expect(await tracker.purgeUser(null, 'alice')).toBe(1);
		expect(await client.redis.hget(key, 'key')).toBeNull();
	} finally { tracker.destroy(); }
});

it('uses primary membership and cursor generations even when replica reads lag', async () => {
	const options = { keyPrefix: driver };
	if (isClusterBackend()) {
		// Let ioredis decide which commands can use a replica. Model a
		// replica that has not received the primary's latest hash writes.
		const lagging = { status: 'ready', sendCommand(cmd) { cmd.resolve(cmd.name === 'hget' ? null : []); } };
		options.scaleReads = (nodes, cmd) => ['hget', 'hgetall'].includes(cmd.name) ? lagging : nodes[0];
	}
	const worker = createBackendClient({ keyPrefix: app, options });
	const presence = createPresence(worker), cursor = createCursor(worker);
	const roster = client.key('presence:topic:{lag}'), hash = client.key('cursor:{lag}');
	const token = 'a'.repeat(22), position = generationKey(hash, token);
	try {
		await client.redis.hset(roster, 'survivor', JSON.stringify({ id: 'survivor' }));
		await client.redis.hset(hash, ACTIVE_FIELD, token);
		await client.redis.hset(position, 'key', JSON.stringify({ user: 'survivor', data: { x: 1 }, ts: Date.now() }));
		if (hashFieldTtl) {
			expect(await presence.purgeUser(null, 'survivor')).toBe(1);
			expect(await client.redis.hget(roster, 'survivor')).toBeNull();
		} else {
			// A downgraded server may hold older rows but cannot expire a
			// receipt. Fail before mutating either hash and keep the row retriable.
			await expect(presence.purgeUser(null, 'survivor')).rejects.toMatchObject({ code: 'ERASURE_INCOMPLETE', removed: 0 });
			expect(await client.redis.hexists(roster, 'survivor')).toBe(1);
			expect(await client.redis.exists(client.key('presence:pending:{lag}'))).toBe(0);
		}
		expect.soft(await cursor.purgeUser(null, 'survivor')).toBe(1);
		expect.soft(await client.redis.hget(hash, 'key')).toBeNull();
		expect(await client.redis.type(position)).not.toBe('hash');
	} finally {
		presence.destroy();
		cursor.destroy();
		await worker.quit();
	}
});

it('discovers realtime roster keys with a literal driver prefix', async () => {
	const key = '__live-presence:room';
	await client.redis.hset(key, 'c:alice', '1', 'd:alice', '{}');
	const store = createForgetStore({}, { redis: client.redis });
	expect((await store.purgeUser(null, 'alice')).rowsAffected.presenceRoster).toBe(2);
	expect(await client.redis.exists(key)).toBe(0);
});
