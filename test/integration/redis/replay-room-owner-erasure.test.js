import { randomUUID } from 'node:crypto';
import { afterEach, beforeEach } from 'vitest';
import { createReplay } from '../../../src/redis/replay.js';
import { mockPlatform } from '../../helpers/mock-platform.js';
import { roomOwnerErasureContract } from '../../helpers/room-owner-erasure-contract.js';
import { createBackendClient, resetBackendKeys } from '../helpers/backend.js';

let client, platform, stores;

beforeEach(() => {
	client = createBackendClient({ keyPrefix: `inttest-room-owner:${randomUUID()}:` });
	platform = mockPlatform();
	stores = [];
});

afterEach(async () => {
	for (const store of stores) store.destroy();
	try { await resetBackendKeys(client); } finally { await client.quit(); }
});

for (const storage of ['sortedset', 'stream']) {
	roomOwnerErasureContract(`redis replay (${storage})`, {
		create: options => { const store = createReplay(client, { storage, ...options }); stores.push(store); return store; },
		platform: () => platform
	});
}
