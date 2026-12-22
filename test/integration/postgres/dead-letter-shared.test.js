import { afterAll, beforeAll, beforeEach, expect, it } from 'vitest';
import { monotonicNow } from '../../../src/shared/runtime.js';
import { createPgClient } from '../../../src/postgres/index.js';
import { createDeadLetter } from '../../../src/postgres/dead-letter.js';
import { sharedDeadLetters } from '../helpers/shared-dead-letters.js';

const table = 'svti_dlq_shared';
let client;
beforeAll(async () => {
	client = createPgClient({ connectionString: process.env.INTEGRATION_POSTGRES_URL, autoShutdown: false });
	const store = createDeadLetter(client, { table, cleanupInterval: 0 });
	try { await store.ready(); } finally { store.destroy(); }
});
beforeEach(() => client.query(`TRUNCATE ${table}, ${table}_purges, ${table}_scopes`));
afterAll(async () => {
	await client.query(`DROP TABLE IF EXISTS ${table}, ${table}_purges, ${table}_scopes, ${table}_pages`);
	await client.query(`DROP FUNCTION IF EXISTS ${table}_scopes_sync()`);
	await client.query('DELETE FROM svti_schema_migrations WHERE table_name = $1', [table]);
	await client.end();
});

sharedDeadLetters(options => createDeadLetter(client, { ...options, table, cleanupInterval: 0 }));

it('rejects lossy erasure identities before they can affect another participant', async () => {
	const store = createDeadLetter(client, {
		table, cleanupInterval: 0, forgetUserId: ({ data }) => data.user, forgetTenantId: () => 'a'
	});
	const rec = user => ({
		webhookId: 'hook', topic: '@s/orders', event: 'changed', data: { user }, attempts: 2,
		error: 'failed', failedAt: Date.now(), startedAt: monotonicNow() - 1000
	});
	try {
		const id = await store.add(rec('\ufffd'));
		for (const bad of ['\ud800', '\udfff', 'a\0b']) {
			expect(() => store.add(rec(bad))).toThrow(/user id/);
			await expect(store.purgeUser('a', bad)).rejects.toThrow(/user id/);
		}
		expect(await store.get(id)).toBeTruthy();
		expect(await store.add(rec('\ufffd'))).toBeTruthy();
		expect(await store.purgeUser('a', '\ufffd')).toBe(2);
	} finally { store.destroy(); }
});
