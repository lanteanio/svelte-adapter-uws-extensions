// Cluster client factory for integration tests. Reads the node list and
// natMap that global-setup-cluster.js exported via process.env.
//
// natMap is essential here: the docker-compose stack puts each node on a
// static bridge-network IP (<subnet>.10 - <subnet>.15) which the cluster
// announces in MOVED redirects. Without the natMap, the ioredis client
// running on the host cannot resolve those IPs and every redirect fails.
import Redis from 'ioredis';

function readEnv() {
	const nodesEnv = process.env.INTEGRATION_REDIS_CLUSTER_NODES;
	if (!nodesEnv) {
		throw new Error(
			'INTEGRATION_REDIS_CLUSTER_NODES not set; cluster integration global-setup did not run'
		);
	}
	const natMapEnv = process.env.INTEGRATION_REDIS_CLUSTER_NAT_MAP;
	if (!natMapEnv) {
		throw new Error('INTEGRATION_REDIS_CLUSTER_NAT_MAP not set');
	}
	const nodes = nodesEnv.split(',').map((s) => {
		const [host, port] = s.trim().split(':');
		return { host, port: Number(port) };
	});
	const natMap = JSON.parse(natMapEnv);
	return { nodes, natMap };
}

// ioredis 5 looks a MOVED address up in its pool as the server announced it, but
// pools the connection under the address from the natMap. The lookup misses, and
// each retry goes to a random master until maxRedirections is used up.
function withMappedLookup(cluster) {
	const pool = cluster.connectionPool;
	const lookup = pool.getInstanceByKey;
	pool.getInstanceByKey = (address) => {
		const mapped = cluster.options.natMap?.[address];
		return lookup.call(pool, mapped ? mapped.host + ':' + mapped.port : address);
	};
	const duplicate = cluster.duplicate;
	cluster.duplicate = (...args) => withMappedLookup(duplicate.apply(cluster, args));
	return cluster;
}

/**
 * Create a connected ioredis Cluster client. Caller owns lifecycle and must
 * `await client.quit()` (or `client.disconnect()`) at teardown.
 *
 * @param {import('ioredis').ClusterOptions} [overrides]
 */
export function clusterClient(overrides = {}) {
	const { nodes, natMap } = readEnv();
	return withMappedLookup(new Redis.Cluster(nodes, {
		natMap,
		// Test-friendly retry/redirect behavior: surface failures fast instead
		// of hanging the test runner.
		maxRedirections: 16,
		retryDelayOnFailover: 100,
		retryDelayOnClusterDown: 100,
		slotsRefreshTimeout: 5000,
		clusterRetryStrategy: (times) => (times >= 3 ? null : 100),
		...overrides
	}));
}

/**
 * A wrapper as an application writes it by hand. createRedisClusterClient
 * refuses a Cluster with an ioredis keyPrefix, this one takes it.
 *
 * @param {import('ioredis').Cluster} redis
 * @param {string} keyPrefix
 */
export function wrapByHand(redis, keyPrefix) {
	const connections = [redis];
	return {
		redis,
		keyPrefix,
		key: (k) => keyPrefix + k,
		duplicate(overrides) {
			const dup = redis.duplicate([], overrides);
			connections.push(dup);
			return dup;
		},
		quit: () => Promise.all(connections.map((c) => c.quit().catch(() => c.disconnect())))
	};
}

// MIGRATE connects from the source server, using its cluster transport. A
// plaintext control client sees the target's plaintext port in CLUSTER SLOTS
// even when node-to-node connections use the target's TLS listener.
export async function migrateSlotKeys(source, destination, address, keys) {
	const [, tlsCluster] = await source.config('GET', 'tls-cluster');
	let port = address.port;
	if (tlsCluster === 'yes') {
		const [, tlsPort] = await destination.config('GET', 'tls-port');
		port = Number(tlsPort);
		if (!Number.isInteger(port) || port < 1 || port > 65535) throw new Error('Missing TLS port for cluster migration');
	}
	return source.migrate(address.host, port, '', 0, 5000, 'REPLACE', 'KEYS', ...keys);
}
