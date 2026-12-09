import { beforeAll, afterAll, expect, it } from 'vitest';
import { createBackendClient, resetBackendKeys } from '../helpers/backend.js';
import { hashFieldTtl, shardedPubsub } from '../helpers/capabilities.js';
import { hashFieldTTLSupport } from '../../../src/shared/redis-version.js';
import { createPresence } from '../../../src/redis/presence.js';
import { createShardedBus } from '../../../src/redis/sharded-pubsub.js';
import { createFunctionLibrary } from '../../../src/redis/functions.js';
import { createDistributedSession } from '../../../src/redis/session.js';
import { createReplay } from '../../../src/redis/replay.js';
import { mockPlatform } from '../../helpers/mock-platform.js';

let client;
beforeAll(() => { client = createBackendClient({ keyPrefix: 'inttest-capabilities:' }); });
afterAll(async () => { await resetBackendKeys(client); await client.quit(); });

it('runs the selected real server and matches its command capabilities', async () => {
	const info = await client.redis.info('server');
	const actual = hashFieldTTLSupport(info);
	const declared = process.env.INTEGRATION_SERVER_LINE;
	if (declared) {
		expect(actual.server.toLowerCase()).toBe(process.env.INTEGRATION_SERVICE);
		expect(actual.version).toBe(declared);
	}
	expect(actual.supported).toBe(hashFieldTtl);
	const commands = await client.redis.call('COMMAND', 'INFO', 'HPEXPIRE', 'SSUBSCRIBE');
	expect(commands[0] !== null).toBe(hashFieldTtl);
	expect(commands[1] !== null).toBe(shardedPubsub);
});

it.runIf(!hashFieldTtl)('refuses distributed presence before writing any presence record', async () => {
	const presence = createPresence(client, { key: 'id' });
	try { await expect(presence.list('room')).rejects.toThrow(/requires Redis 7.4\+ or Valkey 9.0\+/); }
	finally { presence.destroy(); }
	expect(await client.redis.exists(client.key('presence:topic:{room}'))).toBe(0);
});

it.runIf(!shardedPubsub)('refuses sharded pubsub and function libraries below their server floor', async () => {
	const bus = createShardedBus(client);
	try { await expect(bus.activate(mockPlatform())).rejects.toMatchObject({ code: 'SHARDED_REDIS_VERSION_UNSUPPORTED', message: expect.stringMatching(/requires Redis 7 or newer/) }); }
	finally { await bus.deactivate(); }
	const library = createFunctionLibrary(client, "#!lua name=capability_test\nredis.register_function('capability_echo', function() return 1 end)");
	await expect(library.load()).rejects.toThrow(/requires Redis 7 or newer/);
});

it.runIf(!hashFieldTtl)('keeps session erasure and replay dedup bounded with whole-key TTLs', async () => {
	const sessions = createDistributedSession(client, { ttlMs: 30000, forgetUserId: data => data.userId });
	await sessions.set('token', { userId: 'alice' });
	const index = client.key('sess:byuser:alice');
	expect(await client.redis.pttl(index)).toBeGreaterThan(await client.redis.pttl(client.key('sess:token')));
	expect(await sessions.purgeUser(null, 'alice')).toBe(1);
	expect(await sessions.get('token')).toBeNull();
	const replay = createReplay(client, { storage: 'stream', size: 50, idempotencyTtl: 60 });
	const platform = mockPlatform();
	const options = { producerId: 'producer', requestId: 'request' };
	const first = await replay.publishIdempotent(platform, 'room', 'event', { value: 1 }, options);
	const duplicate = await replay.publishIdempotent(platform, 'room', 'event', { value: 1 }, options);
	expect(first.isDuplicate).toBe(false);
	expect(duplicate.isDuplicate).toBe(true);
	const ttl = await client.redis.ttl(client.key('replay:idmp:producer:{room}'));
	expect(ttl).toBeGreaterThan(0);
	expect(ttl).toBeLessThanOrEqual(60);
});
