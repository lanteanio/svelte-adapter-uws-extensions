import { execMultiSlot, firstCommandError, isCluster, visitMasters } from './cluster.js';
import { ConnectionError } from './errors.js';

/** Escape a literal key component for Redis SCAN MATCH. */
export function escapeScanLiteral(value) {
	return value.replace(/[\\*?[\]]/g, '\\$&');
}

/**
 * Iterate `SCAN MATCH pattern COUNT 100` over one node to exhaustion, invoking
 * `onKeys` with each non-empty batch of matched keys. The single definition of
 * the cursor loop, shared by the scan-collect and scan-and-delete helpers.
 *
 * @param {import('ioredis').Redis} node
 * @param {string} pattern
 * @param {(keys: string[]) => Promise<void> | void} onKeys
 */
async function scanNodeBatches(node, pattern, onKeys) {
	let cursor = '0';
	do {
		const [nextCursor, keys] = await node.scan(cursor, 'MATCH', pattern, 'COUNT', 100);
		cursor = nextCursor;
		if (keys.length > 0) await onKeys(keys);
	} while (cursor !== '0');
}

/**
 * Collect every key matching `pattern` across the keyspace without modifying
 * anything - the read-only counterpart of `scanAndUnlink`. Same cluster-aware
 * enumeration (one SCAN per master). Rejects while a master is missing. Returns
 * each matched key once, in no particular order. Both the pattern and returned keys are relative to the driver's
 * keyPrefix, so the results can be passed directly to Redis commands.
 *
 * @param {import('ioredis').Redis | import('ioredis').Cluster} redis
 * @param {string} pattern
 * @returns {Promise<string[]>}
 */
export async function scanKeys(redis, pattern) {
	const found = new Set();
	const outer = redis.options?.keyPrefix || '';
	await scanEach(redis, escapeScanLiteral(outer) + pattern, (keys) => {
		for (const key of keys) found.add(withoutScanPrefix(key, outer));
	});
	return [...found];
}

/**
 * Visit every key matching `pattern` one SCAN batch at a time, across every
 * master on a Cluster, without collecting the whole match set in memory.
 * `onKeys` is awaited before the next batch is fetched. It can get a key twice,
 * as with every SCAN.
 *
 * @param {import('ioredis').Redis | import('ioredis').Cluster} redis
 * @param {string} pattern
 * @param {(keys: string[]) => Promise<void> | void} onKeys
 * @returns {Promise<void>}
 */
export async function scanEach(redis, pattern, onKeys) {
	await visitMasters(redis, (node) => scanNodeBatches(node, pattern, onKeys));
}

function withoutScanPrefix(key, prefix) {
	if (!key.startsWith(prefix)) throw new Error('Redis scan returned a key outside the node prefix');
	return key.slice(prefix.length);
}

async function unlinkBatch(node, keys, cluster) {
	if (!cluster) {
		await node.unlink(...keys);
		return;
	}
	// Each command addresses one slot. Queue the batch on the master that
	// supplied the SCAN cursor and surface individual Redis errors.
	const replies = await execMultiSlot(node, keys.map(key => ['unlink', key]));
	if (!replies || replies.length !== keys.length) throw new ConnectionError('redis', 'missing UNLINK pipeline replies');
	const error = firstCommandError(replies);
	if (error) throw error;
}

/**
 * SCAN with COUNT 100 across the keyspace and UNLINK every match.
 * Used by `clear()` admin methods to delete all keys for a given pattern
 * without blocking the server with a single `KEYS` call.
 *
 * Cluster awareness: ioredis routes a keyless command like `SCAN` to one
 * randomly-sampled node when called against a `Redis.Cluster` instance
 * (see `cluster/index.js#sendCommand` fallback to `getSampleInstance`).
 * Subsequent calls within the same loop may target different nodes, the
 * returned cursor is meaningful only for the node that produced it, and
 * keys owned by other nodes are silently skipped. Worse, batched UNLINK
 * (`unlink k1 k2 k3`) is a multi-key command and ioredis Cluster rejects
 * it with `CROSSSLOT Keys in request don't hash to the same slot` if the
 * batched keys span hash slots - which they routinely do even within a
 * single node's slot range.
 *
 * Fix: visit every master when the client is a Cluster and run an
 * independent SCAN on each. UNLINK
 * one key at a time on Cluster to avoid CROSSSLOT; on standalone, batch
 * UNLINK is still safe and preserves the original throughput shape.
 *
 * @param {import('ioredis').Redis | import('ioredis').Cluster} redis
 * @param {string} pattern
 * @param {(key: string) => boolean} [matches] Check each key without the driver prefix.
 */
export async function scanAndUnlink(redis, pattern, matches) {
	const cluster = isCluster(redis);
	const outer = redis.options?.keyPrefix || '';
	await visitMasters(redis, (node) => {
		// SCAN returns physical keys. UNLINK applies the node connection's
		// keyPrefix itself, which can differ from the Cluster router's prefix.
		const nodePrefix = node.options?.keyPrefix || '';
		return scanNodeBatches(node, escapeScanLiteral(outer) + pattern, async (keys) => {
			if (matches) {
				keys = keys.filter(key => matches(withoutScanPrefix(key, outer)));
				if (!keys.length) return;
			}
			if (nodePrefix) {
				keys = keys.map(key => withoutScanPrefix(key, nodePrefix));
			}
			await unlinkBatch(node, keys, cluster);
		});
	});
}
