import Redis from 'ioredis';
import { isClusterBackend } from './backend.js';

// Independent Cluster clients can learn their replicas at different times.
// Query every fixture node directly for its local CLIENT LIST.
export function pubsubServers(client) {
	return isClusterBackend() ? process.env.INTEGRATION_REDIS_CLUSTER_NODES.split(',').map(address =>
		new Redis('redis://' + address, { lazyConnect: true, maxRetriesPerRequest: 1 })
	) : [client.redis];
}

/**
 * A client whose duplicates (the relay subscribers) carry `name`, so a test
 * can find its own pubsub connections among every other suite's on a shared
 * backend. A Cluster names its node connections through `redisOptions`.
 */
export function namedDuplicates(client, name) {
	const named = Object.create(client);
	named.duplicate = (overrides = {}) => client.duplicate(isClusterBackend()
		? { ...overrides, redisOptions: { ...overrides.redisOptions, connectionName: name } }
		: { ...overrides, connectionName: name });
	return named;
}

/** The pubsub connections called `name` on every node, as `{ server, id }`. */
export async function namedPubsubClients(servers, name) {
	const found = [];
	await Promise.all(servers.map(async (server) => {
		const list = String(await server.call('CLIENT', 'LIST', 'TYPE', 'pubsub'));
		for (const line of list.split('\n')) {
			const fields = new Map(line.trim().split(' ').filter(Boolean).map((kv) => {
				const at = kv.indexOf('=');
				return [kv.slice(0, at), kv.slice(at + 1)];
			}));
			if (fields.get('name') === name) found.push({ server, id: fields.get('id') });
		}
	}));
	return found;
}
