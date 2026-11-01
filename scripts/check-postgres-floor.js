import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { createPgClient } from '../src/postgres/index.js';
import { verifyPostgresVersion } from './check-postgres-support.js';

const composePath = fileURLToPath(new URL('../test/integration/docker-compose.yml', import.meta.url));
const project = process.env.INTEGRATION_COMPOSE_PROJECT ?? 'extensions-postgres-floor';
const port = process.env.INTEGRATION_POSTGRES_HOST_PORT ?? '55432';
function compose(args) {
	const result = spawnSync('docker', ['compose', '-p', project, '-f', composePath, ...args], { stdio: 'inherit', windowsHide: true });
	if (result.error || result.status !== 0) throw result.error ?? new Error('docker compose failed');
}
async function main() {
	assert.ok(['14', '15'].includes(process.env.INTEGRATION_SERVER_LINE), 'refusal lane requires an upstream-supported line below the PostgreSQL 16 package floor');
	try {
		compose(['up', '-d', '--wait', 'postgres']);
		const client = createPgClient({ connectionString: 'postgres://test:test@localhost:' + port + '/test', autoShutdown: false });
		try {
			const result = await client.query('SHOW server_version_num');
			assert.equal(Math.floor(Number(result.rows[0].server_version_num) / 10000), Number(process.env.INTEGRATION_SERVER_LINE));
			await assert.rejects(verifyPostgresVersion(client), /PostgreSQL 16 or newer is required/);
			console.log('PostgreSQL ' + process.env.INTEGRATION_SERVER_LINE + ': real-server preflight refusal verified');
		} finally { await client.end(); }
	} finally { compose(['down', '-v']); }
}
main().catch(error => { console.error(error); process.exitCode = 1; });
