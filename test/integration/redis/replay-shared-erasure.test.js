import { randomUUID } from 'node:crypto';
import { afterEach, beforeEach } from 'vitest';
import { createReplay } from '../../../src/redis/replay.js';
import { mockPlatform } from '../../helpers/mock-platform.js';
import { sharedReplayErasureContract } from '../../helpers/shared-replay-erasure-contract.js';
import { createBackendClient, resetBackendKeys } from '../helpers/backend.js';

let client, platform, stores;

beforeEach(() => {
	client = createBackendClient({ keyPrefix: `inttest-shared-erasure:${randomUUID()}:` });
	platform = mockPlatform();
	stores = [];
});

afterEach(async () => {
	for (const store of stores) store.destroy();
	try { await resetBackendKeys(client); } finally { await client.quit(); }
});

for (const storage of ['sortedset', 'stream']) {
	sharedReplayErasureContract(`redis replay (${storage})`, {
		create: options => { const store = createReplay(client, { storage, ...options }); stores.push(store); return store; },
		platform: () => platform
	});
}
