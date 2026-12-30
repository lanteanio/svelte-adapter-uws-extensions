import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { clusterReady } from './helpers/cluster-ready.js';
import { removeFailedStack, runCompose, stopStack } from './helpers/failed-start.js';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const composePath = path.join(__dirname, 'docker-compose.cluster.yml');

// Host ports default to a 6-port range starting at 27000. Override via env
// when running multiple cluster stacks in parallel (several checkouts, CI
// matrix jobs, etc.):
//   INTEGRATION_REDIS_CLUSTER_HOST_PORT_BASE=28000 \
//   INTEGRATION_COMPOSE_PROJECT=my-stack \
//   npm run test:integration:cluster
const BASE_PORT = Number(process.env.INTEGRATION_REDIS_CLUSTER_HOST_PORT_BASE) || 27000;
const NODE_PORTS = [
	BASE_PORT,
	BASE_PORT + 1,
	BASE_PORT + 2,
	BASE_PORT + 3,
	BASE_PORT + 4,
	BASE_PORT + 5
];

// The standalone stack reads the same variable, so this stack appends a
// suffix: one exported project name never names two compose projects.
const PROJECT_NAME = process.env.INTEGRATION_COMPOSE_PROJECT
	? `${process.env.INTEGRATION_COMPOSE_PROJECT}-cluster`
	: (BASE_PORT === 27000
		? 'svelte-adapter-uws-extensions-cluster'
		: `svelte-adapter-uws-ext-cluster-${BASE_PORT}`);

// The cluster nodes use static IPs <subnet>.10 - <subnet>.15 inside the
// bridge network (INTEGRATION_REDIS_CLUSTER_SUBNET, default 10.249.0, outside
// Docker's default address pools). The natMap lets ioredis on the host
// translate those IPs back to 127.0.0.1:<host-port> when it follows MOVED
// redirects.
const DEFAULT_SUBNET = '10.249.0';
// A bridge subnet is a /24 prefix such as 10.249.0; compose receives the same
// value, so node addresses and the natMap always agree.
function subnetPrefix(value, fallback) {
	const prefix = value || fallback;
	const parts = prefix.split('.');
	if (parts.length !== 3 || parts.some((part) => !/^(0|[1-9]\d{0,2})$/.test(part) || Number(part) > 255)) {
		throw new Error(`Expected a /24 subnet prefix such as 10.249.0, got ${prefix}`);
	}
	return prefix;
}
const SUBNET = subnetPrefix(process.env.INTEGRATION_REDIS_CLUSTER_SUBNET, DEFAULT_SUBNET);
const NAT_MAP = Object.fromEntries(NODE_PORTS.map((port, index) => [
	`${SUBNET}.${10 + index}:6379`,
	{ host: '127.0.0.1', port }
]));

function compose(args, opts = {}) {
	const result = runCompose(
		'docker',
		['compose', '-p', PROJECT_NAME, '-f', composePath, ...args],
		{
			stdio: opts.silent ? 'pipe' : 'inherit',
			encoding: 'utf8',
			env: {
				...process.env,
				INTEGRATION_REDIS_CLUSTER_SUBNET: SUBNET,
				INTEGRATION_REDIS_CLUSTER_NODE_TIMEOUT_MS: String(opts.nodeTimeoutMs ?? 5000),
				INTEGRATION_REDIS_CLUSTER_HOST_PORT_BASE: String(NODE_PORTS[0]),
				INTEGRATION_REDIS_CLUSTER_NODE_1_PORT: String(NODE_PORTS[1]),
				INTEGRATION_REDIS_CLUSTER_NODE_2_PORT: String(NODE_PORTS[2]),
				INTEGRATION_REDIS_CLUSTER_NODE_3_PORT: String(NODE_PORTS[3]),
				INTEGRATION_REDIS_CLUSTER_NODE_4_PORT: String(NODE_PORTS[4]),
				INTEGRATION_REDIS_CLUSTER_NODE_5_PORT: String(NODE_PORTS[5])
			}
		}
	);
	if (result.error) {
		throw new Error(
			`docker compose failed: ${result.error.message}\n` +
			'Cluster integration tests require Docker. Start Docker and re-run.'
		);
	}
	if (result.status !== 0) {
		throw new Error(`docker compose ${args.join(' ')} exited with code ${result.status}`);
	}
	return result;
}

/**
 * Remove this tier's Compose project, whatever state it is in. Safe to call
 * before `up` has run or after it failed part way, so a caller can register it
 * before starting the stack.
 */
export function composeDown() {
	compose(['down', '-v']);
}

export default async function setup({ largeRelayBuffers = false } = {}) {
	// Vitest globalSetup runs in a separate context; tests read these via
	// process.env. Tests should use `clusterClient()` from helpers/ which
	// reads INTEGRATION_REDIS_CLUSTER_NODES + INTEGRATION_REDIS_CLUSTER_NAT_MAP.
	process.env.INTEGRATION_REDIS_CLUSTER_NODES = NODE_PORTS
		.map((p) => `127.0.0.1:${p}`)
		.join(',');
	process.env.INTEGRATION_REDIS_CLUSTER_NAT_MAP = JSON.stringify(NAT_MAP);

	console.log(`[integration-cluster] starting docker compose stack (project=${PROJECT_NAME})...`);
	try {
		const extraFiles = largeRelayBuffers ? ['-f', path.join(__dirname, 'docker-compose.cluster-relay.yml')] : [];
		// Redis 6.2 forwards the 8,192-message mirror burst as over 18 MiB per
		// peer. Its TLS write loop can still be draining when the 5 s fault-test
		// setting reconnects the link and discards buffered publications.
		const legacyRelay = largeRelayBuffers && process.env.INTEGRATION_SERVER_LINE === '6.2';
		// Without --wait, which fails when cluster-init has already ended. It starts
		// once every node is healthy.
		compose([...extraFiles, 'up', '-d'], { nodeTimeoutMs: legacyRelay ? 30000 : 5000 });
		console.log('[integration-cluster] containers healthy; waiting for cluster bootstrap...');
		await clusterReady();
	} catch (error) {
		removeFailedStack(composeDown, PROJECT_NAME, composePath);
		throw error;
	}
	console.log(
		`[integration-cluster] cluster ready (${NODE_PORTS.length} nodes at ` +
		`127.0.0.1:${NODE_PORTS[0]}-${NODE_PORTS[NODE_PORTS.length - 1]})`
	);

	return async () => {
		console.log('[integration-cluster] tearing down docker compose stack...');
		await stopStack(PROJECT_NAME, composePath);
	};
}
