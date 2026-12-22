import { afterAll, beforeAll } from 'vitest';
import { createPgClient } from '../../../src/postgres/index.js';
import { POSTGRES_STORES, purgeUserLiveContract } from '../../helpers/purge-user-contract.js';

// A schema of its own takes every table, function and migration record with it.
const SCHEMA = 'purge_user_contract';
let admin, client;

beforeAll(async () => {
	const url = new URL(process.env.INTEGRATION_POSTGRES_URL);
	admin = createPgClient({ connectionString: url.href, autoShutdown: false });
	await admin.query(`DROP SCHEMA IF EXISTS ${SCHEMA} CASCADE`);
	await admin.query(`CREATE SCHEMA ${SCHEMA}`);
	url.searchParams.set('options', `-c search_path=${SCHEMA}`);
	client = createPgClient({ connectionString: url.href, autoShutdown: false });
});
afterAll(async () => {
	await client.end();
	try { await admin.query(`DROP SCHEMA ${SCHEMA} CASCADE`); } finally { await admin.end(); }
});

for (const entry of POSTGRES_STORES) purgeUserLiveContract(entry, () => client, { cleanupInterval: 0 });
