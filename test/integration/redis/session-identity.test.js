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
