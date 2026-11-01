import { spawnSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { setTimeout } from 'node:timers/promises';
import { createPgClient } from '../../src/postgres/index.js';
import { removeFailedStack } from './helpers/failed-start.js';
import { verifyPostgresVersion } from '../../scripts/check-postgres-support.js';

const composePath = fileURLToPath(new URL('./docker-compose.pgbouncer.yml', import.meta.url));
const postgres = process.env.INTEGRATION_POSTGRES_HOST_PORT || '55432';
const session = process.env.INTEGRATION_PGBOUNCER_SESSION_PORT || '55433';
const transaction = process.env.INTEGRATION_PGBOUNCER_TRANSACTION_PORT || '55434';
// Suffixed like the other stacks so one exported project name never names
// two compose projects.
const project = process.env.INTEGRATION_COMPOSE_PROJECT
	? process.env.INTEGRATION_COMPOSE_PROJECT + '-pgbouncer'
	: 'extensions-pgbouncer-' + postgres;
function compose(args) {
	const result = spawnSync('docker', ['compose', '-p', project, '-f', composePath, ...args], { stdio: 'inherit', windowsHide: true });
	if (result.error || result.status !== 0) throw result.error || new Error('PgBouncer compose failed: ' + args.join(' '));
}
async function ready(url) {
	let last;
	for (let attempt = 0; attempt < 30; attempt++) {
		const client = createPgClient({ connectionString: url, autoShutdown: false, options: { statement_timeout: 0, query_timeout: 1000, connectionTimeoutMillis: 1000 } });
		try {
			const version = await verifyPostgresVersion(client);
			const expected = process.env.INTEGRATION_POSTGRES_LINE;
			if (expected && version.major !== Number(expected)) throw new Error('PgBouncer backend expected PostgreSQL ' + expected + ', received ' + version.major);
			return;
		} catch (error) { last = error; } finally { await client.end(); }
		await setTimeout(100);
	}
	throw last;
}
export default async function setup() {
	const url = port => 'postgres://test:test@127.0.0.1:' + port + '/test';
	process.env.INTEGRATION_POSTGRES_URL = url(postgres);
	process.env.INTEGRATION_PGBOUNCER_SESSION_URL = url(session);
	process.env.INTEGRATION_PGBOUNCER_TRANSACTION_URL = url(transaction);
	try {
		compose(['up', '-d', '--wait']);
		await Promise.all([ready(url(session)), ready(url(transaction))]);
	} catch (error) { removeFailedStack(() => compose(['down', '-v']), project, composePath); throw error; }
	return () => compose(['down', '-v']);
}
