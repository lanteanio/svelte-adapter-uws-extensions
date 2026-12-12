import { randomUUID } from 'node:crypto';
import { expect } from 'vitest';
import { createPgClient } from 'svelte-adapter-uws-extensions/postgres';
import { createForgetClusterStore } from 'svelte-adapter-uws-extensions/postgres/forget-jobs';
import { forgetFixtureMigrations } from '../helpers/postgres-schema.js';
import { exerciseWorkers, realtimeTest, workers } from '../helpers/forget-cluster-workers.js';

realtimeTest('confirms all PostgreSQL erasure slots after polling, pause, death and late startup', async () => {
	const namespace = randomUUID();
	const table = 'svti_fcw_' + namespace.replaceAll('-', '');
	const client = createPgClient({ connectionString: process.env.INTEGRATION_POSTGRES_URL, autoShutdown: false });
	const store = createForgetClusterStore(client, { namespace, workers, table });
	const row = async job => (await client.query(`SELECT intent IS NOT NULL AS pending,
		expires_at > extract(epoch FROM statement_timestamp()) * 1000 AS retained
		FROM ${table}_requests WHERE namespace=$1 AND id=$2`, [namespace, job])).rows[0];
	try {
		await store.ready();
		await client.query(`CREATE TABLE ${table}_profiles (id text PRIMARY KEY, purges integer DEFAULT 0)`);
		await client.query(`INSERT INTO ${table}_profiles (id) VALUES ('target'), ('control')`);
		const job = await exerciseWorkers(store, { namespace, table, backend: 'postgres' }, async id => {
			expect(await row(id)).toEqual({ pending: true, retained: null });
		});
		expect(await row(job)).toEqual({ pending: false, retained: true });
		expect((await client.query(`SELECT * FROM ${table}_profiles`)).rows).toEqual([{ id: 'control', purges: 1 }]);
	} finally {
		try {
			await client.query(`DROP TABLE IF EXISTS ${table}_requests, ${table}, ${table}_profiles`);
			await forgetFixtureMigrations(client, [table]);
		} finally { await client.end(); }
	}
}, 60000);
