import { afterAll, beforeAll, expect, it } from 'vitest';
import { createPgClient } from '../../../src/postgres/index.js';
import { createIdempotencyStore } from '../../../src/postgres/idempotency.js';
import { expectExactTenantErasure, expectNumericUserErasure } from '../../helpers/idempotency-tenant-scope.js';
let client, store;
const table = 'svti_idempotency_erasure_owner';
beforeAll(async () => {
	client = createPgClient({ connectionString: process.env.INTEGRATION_POSTGRES_URL, autoShutdown: false });
	store = createIdempotencyStore(client, { table, cleanupInterval: 0 });
	await store.ready();
});
afterAll(async () => {
	store?.destroy();
	await client?.query(`DROP TABLE IF EXISTS ${table}`);
	await client?.end();
});
it('cannot resurrect an erased pending PostgreSQL owner by committing later', async () => {
	const slot = await store.acquire('pending', 60, { tenant: 'tenant-a', user: 'alice' });
	expect(await store.purgeUser('tenant-a', 'alice')).toBe(1);
	await expect(slot.commit({ private: 'result' })).rejects.toMatchObject({ code: 'IDEMPOTENCY_LEASE_LOST' });
	expect((await client.query(`SELECT count(*) AS count FROM ${table}`)).rows[0].count).toBe('0');
});
it('refuses a missing tenant and matches every other one exactly', () => expectExactTenantErasure(store));
it('finds the results of a numeric user', async () => {
	await store.clear();
	await expectNumericUserErasure(store);
});
it('removes an older row with an empty tenant from the untenanted scope only', async () => {
	await (await store.acquire('old', 60, { user: 'ann', tenant: null })).commit('old');
	await client.query(`UPDATE ${table} SET tenant_id = '' WHERE svti_idempotency_key = 'old'`);
	expect(await store.purgeUser('a', 'ann')).toBe(0);
	expect(await store.purgeUser(null, 'ann')).toBe(1);
});
