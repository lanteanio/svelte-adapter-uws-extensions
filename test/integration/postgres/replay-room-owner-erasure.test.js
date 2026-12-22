import { afterAll, afterEach, beforeAll, beforeEach } from 'vitest';
import { createPgClient } from '../../../src/postgres/index.js';
import { createReplay } from '../../../src/postgres/replay.js';
import { mockPlatform } from '../../helpers/mock-platform.js';
import { roomOwnerErasureContract } from '../../helpers/room-owner-erasure-contract.js';
import { forgetFixtureMigrations } from '../helpers/postgres-schema.js';

const TABLE = 'svti_replay_room_owner';
let client, platform, stores;

const create = options => {
	const store = createReplay(client, { table: TABLE, cleanupInterval: 0, ...options });
	stores.push(store);
	return store;
};
async function drop() {
	await client.query(`DROP TABLE IF EXISTS ${TABLE}, ${TABLE}_seq`);
	await forgetFixtureMigrations(client, [TABLE]);
}

beforeAll(() => { client = createPgClient({ connectionString: process.env.INTEGRATION_POSTGRES_URL, autoShutdown: false }); });
beforeEach(async () => { await drop(); platform = mockPlatform(); stores = []; });
afterEach(() => { for (const store of stores) store.destroy(); });
afterAll(async () => { try { await drop(); } finally { await client.end(); } });

roomOwnerErasureContract('postgres replay', { create, platform: () => platform });
