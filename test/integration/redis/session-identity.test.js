import { beforeAll, beforeEach, afterAll, expect, it } from 'vitest';
import { createDistributedSession } from '../../../src/redis/session.js';
import { createBackendClient, resetBackendKeys } from '../helpers/backend.js';
import { sessionIdentityContract } from '../../helpers/session-identity-contract.js';
let client;
beforeAll(() => { client = createBackendClient({ keyPrefix: 'inttest-session-identity:' }); });
beforeEach(async () => { await resetBackendKeys(client); });
afterAll(async () => { await client.quit(); });
sessionIdentityContract(() => client);

it('detects an earlier session inside literal driver and application prefixes', async () => {
	const prefixed = createBackendClient({
		keyPrefix: 'inttest-session-identity:[app]:',
		options: { keyPrefix: 'inttest-[driver]:' }
	});
	const keyPrefix = 's?:';
	const legacyKey = prefixed.key(keyPrefix + 'old');
	const marker = prefixed.key(keyPrefix + 'identity:v1:legacy');
	try {
		await prefixed.redis.set(legacyKey, JSON.stringify({ userId: 'target' }), 'PX', 30_000);
		const sessions = createDistributedSession(prefixed, {
			keyPrefix, forgetIdentity: data => ({ tenantId: 'tenant', userId: data.userId })
		});
		await expect(sessions.purgeUser('tenant', 'target')).rejects.toMatchObject({
			code: 'ERASURE_INCOMPLETE', legacyResidue: true
		});
		expect(JSON.parse(await prefixed.redis.get(marker)).state).toBe('residue');
	} finally {
		try {
			await Promise.all([prefixed.redis.unlink(legacyKey), prefixed.redis.unlink(marker)]);
		} finally { await prefixed.quit(); }
	}
});

it.each([null, -1, 1000, 3600000])('retains an atomic whole-key erasure fence with initial TTL %s', async (ttl) => {
	const fallback = createBackendClient({ keyPrefix: 'inttest-session-fence:' });
	// Exercise the same whole-key fallback on every backend, even when it also
	// supports hash-field expiry. Redis 6.2 runs this path without the override.
	await fallback.redis.ping();
	fallback.redis.info = async () => 'redis_version:6.2.24\r\n';
	const index = fallback.key('sess:identity:v1:byuser:' + Buffer.from('["acme","u1"]').toString('base64url'));
	const store = createDistributedSession(fallback, { forgetIdentity: (value) => value.owner });
	try {
		await resetBackendKeys(fallback);
		if (ttl !== null) {
			await fallback.redis.hset(index, 'identity:erasure', '0');
			if (ttl >= 0) await fallback.redis.pexpire(index, ttl);
		}
		expect(await store.purgeUser('acme', 'u1')).toBe(0);
		expect(await fallback.redis.hget(index, 'identity:erasure')).toBe('1');
		const remaining = await fallback.redis.pttl(index);
		const expected = Math.max(60000, ttl ?? 0);
		expect(remaining).toBeGreaterThan(expected - 5000);
		expect(remaining).toBeLessThanOrEqual(expected);
		await Promise.all(Array.from({ length: 4 }, () => store.purgeUser('acme', 'u1')));
		expect(await fallback.redis.hget(index, 'identity:erasure')).toBe('5');
	} finally {
		await resetBackendKeys(fallback);
		await fallback.quit();
	}
});

it('rejects a malformed erasure fence without deleting records and can retry after repair', async () => {
	const fallback = createBackendClient({ keyPrefix: 'inttest-session-fence-error:' });
	await fallback.redis.ping();
	fallback.redis.info = async () => 'redis_version:6.2.24\r\n';
	const index = fallback.key('sess:identity:v1:byuser:' + Buffer.from('["acme","u1"]').toString('base64url'));
	const value = { owner: { tenantId: 'acme', userId: 'u1' } };
	const store = createDistributedSession(fallback, { forgetIdentity: (data) => data.owner, refreshOnGet: false });
	try {
		await resetBackendKeys(fallback);
		await store.set('token', value);
		await fallback.redis.hset(index, 'identity:erasure', 'invalid');
		await expect(store.purgeUser('acme', 'u1')).rejects.toMatchObject({ code: 'ERASURE_INDEX_INCOMPLETE', removed: 0 });
		expect(await store.get('token')).toEqual(value);
		await fallback.redis.hset(index, 'identity:erasure', '0');
		expect(await store.purgeUser('acme', 'u1')).toBe(1);
		expect(await store.get('token')).toBeNull();
	} finally {
		await resetBackendKeys(fallback);
		await fallback.quit();
	}
});


it('replaces an inherited field expiry with the whole-key fence', async ({ skip }) => {
	const fallback = createBackendClient({ keyPrefix: 'inttest-session-fence-mixed:' });
	try {
		await fallback.redis.ping();
		const commands = await fallback.redis.call('COMMAND', 'INFO', 'HPEXPIRE');
		if (!commands[0]) return skip();
		fallback.redis.info = async () => 'redis_version:6.2.24\r\n';
		const index = fallback.key('sess:identity:v1:byuser:' + Buffer.from('["acme","u1"]').toString('base64url'));
		const store = createDistributedSession(fallback, { forgetIdentity: (value) => value.owner });
		await resetBackendKeys(fallback);
		await fallback.redis.hset(index, 'identity:erasure', '9007199254740992', 'other-token', '1');
		await fallback.redis.hpexpire(index, 10000, 'FIELDS', 2, 'identity:erasure', 'other-token');
		await fallback.redis.pexpire(index, 3600000);
		expect(await store.purgeUser('acme', 'u1')).toBe(0);
		expect(await fallback.redis.hget(index, 'identity:erasure')).toBe('9007199254740993');
		expect(await fallback.redis.call('HPTTL', index, 'FIELDS', 1, 'identity:erasure')).toEqual([-1]);
		expect(await fallback.redis.pttl(index)).toBeGreaterThan(3595000);
	} finally {
		await resetBackendKeys(fallback);
		await fallback.quit();
	}
});
