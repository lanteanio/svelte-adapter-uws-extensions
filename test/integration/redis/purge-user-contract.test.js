import { randomUUID } from 'node:crypto';
import { afterEach, describe } from 'vitest';
import { REDIS_STORES, purgeUserLiveContract } from '../../helpers/purge-user-contract.js';
import { createBackendClient, resetBackendKeys } from '../helpers/backend.js';
import { hashFieldTtl } from '../helpers/capabilities.js';

let client;
const open = () => client = createBackendClient({ keyPrefix: `inttest-purge-contract:${randomUUID()}:` });
afterEach(async () => {
	try { await resetBackendKeys(client); } finally { await client.quit(); }
});

for (const entry of REDIS_STORES) {
	// Presence needs per-field expiry.
	if (entry.module === 'redis/presence.js') describe.runIf(hashFieldTtl)('per-field expiry', () => purgeUserLiveContract(entry, open));
	else purgeUserLiveContract(entry, open);
}
