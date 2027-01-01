import { spawn } from 'node:child_process';
import { createServer } from 'node:net';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { createBackendClient } from './backend.js';

const directory = path.dirname(path.dirname(fileURLToPath(import.meta.url)));

/** Which product the tier runs against, asked of its shared server. */
async function tierService() {
	const client = createBackendClient();
	try { return /^server_name:valkey/m.test(await client.redis.info('server')) ? 'valkey' : 'redis'; }
	finally { await client.quit(); }
}

const isFree = (port) => new Promise((resolve) => {
	const server = createServer();
	server.once('error', () => resolve(false));
	server.listen(port, '127.0.0.1', () => server.close(() => resolve(true)));
});

// Docker takes the port a moment later, and once more after each stop. A port
// that the system picks can become the local end of a connection until then.
// These are below the ones it gives to connections.
async function freePort() {
	let port;
	do port = 20000 + Math.floor(Math.random() * 5000); while (!await isFree(port));
	return port;
}

/**
 * A server of its own that a test can stop and start again on the same port,
 * without taking the shared one away from the other suites. It runs the image
 * of the tier: Valkey on the Valkey tiers, Redis otherwise.
 */
export async function restartableServer() {
	const service = await tierService();
	const port = await freePort();
	const file = path.join(directory, service === 'valkey' ? 'docker-compose.valkey.yml' : 'docker-compose.yml');
	const project = (process.env.INTEGRATION_COMPOSE_PROJECT ?? 'svelte-adapter-uws-ext') + '-restart-' + port;
	const env = { ...process.env, [`INTEGRATION_${service.toUpperCase()}_HOST_PORT`]: String(port) };
	const compose = (...args) => new Promise((resolve, reject) => {
		const child = spawn('docker', ['compose', '-p', project, '-f', file, ...args], { env, windowsHide: true, stdio: ['ignore', 'ignore', 'pipe'] });
		let stderr = '';
		child.stderr.on('data', (chunk) => { stderr += chunk; });
		child.on('error', reject);
		child.on('close', (code) => code === 0 ? resolve() : reject(new Error(`docker compose ${args[0]} failed: ${stderr}`)));
	});
	return {
		url: 'redis://127.0.0.1:' + port,
		start: () => compose('up', '-d', '--wait', service),
		stop: () => compose('stop', '-t', '1', service),
		remove: () => compose('down', '-v')
	};
}
