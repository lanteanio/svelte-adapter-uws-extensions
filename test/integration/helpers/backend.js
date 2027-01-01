// DRY env-switched backend for the integration suites.
//
// The same test bodies run against two backends, selected by the
// INTEGRATION_BACKEND env var (default 'solo'):
//   - 'solo'    : a standalone Redis via createRedisClient (the default tier).
//   - 'cluster' : a real Redis or Valkey Cluster (3 masters + 3 replicas)
//                 via createRedisClusterClient, or a wrapper written by
//                 hand for a Cluster with an ioredis keyPrefix.
import { createRedisClient, createRedisClusterClient } from '../../../src/redis/index.js';
import { scanAndUnlink } from '../../../src/shared/redis-scan.js';
import { clusterClient, wrapByHand } from './cluster-client.js';
import { isCluster } from '../../../src/shared/cluster.js';

/** @typedef {import('../../../src/redis/index.js').RedisClient | import('../../../src/redis/index.js').RedisClusterClient} BackendClient */

/** The active backend mode. Read lazily so vitest env injection ordering does not matter. */
export function backendMode() {
	return process.env.INTEGRATION_BACKEND === 'cluster' ? 'cluster' : 'solo';
}

/** True when the suites are running against the real Redis Cluster. */
export function isClusterBackend() {
	return backendMode() === 'cluster';
}

/**
 * Cluster-correct per-suite key reset. Routes through the same `scanAndUnlink`
 * the plugins use, which on a cluster fans SCAN across every master node and
 * UNLINKs one key at a time (so it neither misses other-node keys nor
 * cross-slots a batched UNLINK), and on solo is an ordinary SCAN + UNLINK. Use
 * in `beforeEach` instead of a bare `client.redis.scan()` loop so the cluster
 * mirror's gap map reflects plugin behavior, not test-harness cleanup that only
 * swept one node.
 * @param {BackendClient} client
 * @param {string} [pattern] - defaults to every key under the client's prefix
 */
export async function resetBackendKeys(client, pattern) {
	const target = pattern || client.key('*');
	// Restart the scan after a dropped connection. Cluster retries pick up the
	// current masters. On standalone the offline queue is disabled, so even
	// the first SCAN can fail while the client reconnects.
	let lastErr;
	for (let attempt = 0; attempt < 5; attempt++) {
		try {
			// A newly constructed Cluster has no master list until discovery.
			if (isCluster(client.redis) && client.redis.status !== 'ready') await client.redis.ping();
			await scanAndUnlink(client.redis, target);
			return;
		} catch (err) {
			lastErr = err;
			const msg = (err && err.message) || '';
			const closed = err?.code === 'CONNECTION_FAILED' && msg === 'redis: connection closed' && client.redis.status !== 'end';
			if (!closed && !/Connection is closed|ECONNRESET|CLUSTERDOWN|Failed to refresh slots|ETIMEDOUT/i.test(msg)) {
				throw err;
			}
			await new Promise((r) => setTimeout(r, 100 * (attempt + 1)));
		}
	}
	throw lastErr;
}

/**
 * Lose every key under the client's prefix in one step, as Redis does when it
 * restarts empty. `resetBackendKeys` deletes one key at a time on a Cluster, and
 * a heartbeat can write part of them back in between. The keys share a slot.
 * @param {BackendClient} client
 */
export async function loseBackendKeys(client) {
	const nodes = isCluster(client.redis) ? /** @type {any} */ (client.redis).nodes('master') : [client.redis];
	for (const node of nodes) {
		const found = new Set();
		let cursor = '0';
		do {
			const [next, keys] = await node.scan(cursor, 'MATCH', client.key('*'), 'COUNT', 1000);
			for (const key of keys) found.add(key);
			cursor = next;
		} while (cursor !== '0');
		if (found.size > 0) await node.unlink(...found);
	}
}

/**
 * Count keys matching a pattern across the backend, cluster-aware. On a cluster
 * it scans every master node (a keyless KEYS/SCAN otherwise lands on a single
 * sampled node and misses the rest); on standalone it is a single SCAN loop.
 *
 * @param {BackendClient} client
 * @param {string} [pattern] - defaults to every key under the client's prefix
 * @returns {Promise<number>}
 */
export async function countBackendKeys(client, pattern) {
	const target = pattern || client.key('*');
	const redis = client.redis;
	const nodes = isCluster(redis) ? /** @type {any} */ (redis).nodes('master') : [redis];
	let count = 0;
	for (const node of nodes) {
		let cursor = '0';
		do {
			const [next, keys] = await node.scan(cursor, 'MATCH', target, 'COUNT', 100);
			cursor = next;
			count += keys.length;
		} while (cursor !== '0');
	}
	return count;
}

/**
 * Set a server CONFIG parameter on every master, cluster-aware. CONFIG is a
 * per-node command and keyspace notifications fire on the node that owns the key,
 * so on a cluster the parameter must be set on each master (a single
 * `cluster.config('SET', ...)` lands on one sampled node and leaves the others
 * unconfigured); on solo it is the one node.
 *
 * @param {BackendClient} client
 * @param {string} param
 * @param {string} value
 */
export async function setBackendConfig(client, param, value) {
	const redis = client.redis;
	const nodes = isCluster(redis) ? /** @type {any} */ (redis).nodes('master') : [redis];
	await Promise.all(nodes.map((node) => node.config('SET', param, value)));
}

/**
 * Construct a RedisClient-shaped backend for an integration suite.
 *
 * Drop-in for the suites' previous `createRedisClient({ url, keyPrefix,
 * autoShutdown: false })` - pass only `keyPrefix` (plus any ioredis option
 * overrides under `options`); the URL / node list and the autoShutdown:false
 * default are resolved per mode here, so a suite never references
 * INTEGRATION_REDIS_URL directly.
 *
 * @param {{ keyPrefix?: string, options?: import('ioredis').RedisOptions | import('ioredis').ClusterOptions }} [opts]
 * @returns {BackendClient}
 */
export function createBackendClient(opts = {}) {
	const keyPrefix = opts.keyPrefix || '';

	if (backendMode() === 'cluster') {
		if (!process.env.INTEGRATION_REDIS_CLUSTER_NODES) {
			throw new Error(
				'INTEGRATION_BACKEND=cluster but INTEGRATION_REDIS_CLUSTER_NODES is unset; ' +
				'the cluster global-setup did not run'
			);
		}
		// Patient connection settings for the mirror tier. The suite fan-out
		// creates many short-lived cluster clients against the shared 6-node stack,
		// and clusterClient's default test-fast retry (give up after 3 tries) makes
		// a freshly-created client surface a transient "Connection is closed" when
		// its initial slot-refresh races under that contention. A bounded-but-patient
		// retry + ready-check rides out the establishment window without risking a
		// hang (the cluster is already cluster_state:ok by the time global-setup
		// returns). Caller-supplied options still win via the trailing spread.
		const clusterOpts = {
			enableReadyCheck: true,
			clusterRetryStrategy: (times) => (times >= 30 ? null : Math.min(times * 50, 500)),
			...opts.options
		};
		const cluster = clusterClient(clusterOpts);
		if (clusterOpts.keyPrefix) return wrapByHand(cluster, keyPrefix);
		return createRedisClusterClient(cluster, { keyPrefix, autoShutdown: false });
	}

	const url = process.env.INTEGRATION_REDIS_URL;
	if (!url) {
		throw new Error('INTEGRATION_REDIS_URL not set; the standalone global-setup did not run');
	}
	return createRedisClient({
		url,
		keyPrefix,
		autoShutdown: false,
		...(opts.options ? { options: opts.options } : {})
	});
}
