import { execMultiSlot, firstCommandError, isCluster } from './cluster.js';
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
 * The cluster-aware set of nodes a keyspace scan must cover. A keyless command
 * like `SCAN` routes to ONE randomly-sampled node on a `Redis.Cluster`, returns
 * a cursor meaningful only for that node, and silently omits keys owned by the
 * others - so a cluster scan must enumerate each master independently. On a
 * standalone the single connection is the only node.
 *
 * @param {import('ioredis').Redis | import('ioredis').Cluster} redis
 * @returns {Array<import('ioredis').Redis>}
 */
function scanTargets(redis) {
	const nodes = isCluster(redis) ? /** @type {any} */ (redis).nodes('master') : [redis];
	if (nodes.length === 0) throw new ConnectionError('redis', 'cluster has no known masters to scan');
	return nodes;
}

// A newly created ioredis Cluster can have no master connections until its
// first slot discovery. Use its normal command queue and connection policy.
export async function initialTargets(redis) {
	if (isCluster(redis) && ['wait', 'connecting', 'connect'].includes(redis.status) && !redis.nodes('master').length) {
		await redis.ping();
	}
	return scanTargets(redis);
}

/**
 * The nodes a keyspace scan must cover, for a caller that drives the SCAN
 * cursor itself (to resume it later, for example). See scanTargets.
 *
 * @param {import('ioredis').Redis | import('ioredis').Cluster} redis
 * @returns {Array<import('ioredis').Redis>}
 */
export function scanNodes(redis) {
	return scanTargets(redis);
}

/**
 * Collect every key matching `pattern` across the keyspace without modifying
 * anything - the read-only counterpart of `scanAndUnlink`. Same cluster-aware
 * enumeration (one SCAN per master). Returns the matched keys in no particular
 * order. Both the pattern and returned keys are relative to the driver's
 * keyPrefix, so the results can be passed directly to Redis commands.
 *
 * @param {import('ioredis').Redis | import('ioredis').Cluster} redis
 * @param {string} pattern
 * @returns {Promise<string[]>}
 */
export async function scanKeys(redis, pattern) {
	const found = [];
	const outer = redis.options?.keyPrefix || '';
	await scanEach(redis, escapeScanLiteral(outer) + pattern, (keys) => {
		for (const key of keys) found.push(withoutScanPrefix(key, outer));
	});
	return found;
}

/**
 * Visit every key matching `pattern` one SCAN batch at a time, across every
 * master on a Cluster, without collecting the whole match set in memory.
 * `onKeys` is awaited before the next batch is fetched.
 *
 * @param {import('ioredis').Redis | import('ioredis').Cluster} redis
 * @param {string} pattern
 * @param {(keys: string[]) => Promise<void> | void} onKeys
 * @returns {Promise<void>}
 */
export async function scanEach(redis, pattern, onKeys) {
	for (const node of await initialTargets(redis)) {
		await scanNodeBatches(node, pattern, onKeys);
	}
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
 * Fix: explicitly enumerate master nodes when the client is a Cluster
 * (detected via `typeof redis.nodes === 'function'`, the canonical
 * Cluster API surface) and run an independent SCAN per master. UNLINK
 * one key at a time on Cluster to avoid CROSSSLOT; on standalone, batch
 * UNLINK is still safe and preserves the original throughput shape.
 *
 * @param {import('ioredis').Redis | import('ioredis').Cluster} redis
 * @param {string} pattern
 */
export async function scanAndUnlink(redis, pattern) {
	const cluster = isCluster(redis);
	const outer = redis.options?.keyPrefix || '';
	for (const node of await initialTargets(redis)) {
		// SCAN returns physical keys. UNLINK applies the node connection's
		// keyPrefix itself, which can differ from the Cluster router's prefix.
		const nodePrefix = node.options?.keyPrefix || '';
		await scanNodeBatches(node, escapeScanLiteral(outer) + pattern, async (keys) => {
			if (nodePrefix) {
				keys = keys.map(key => withoutScanPrefix(key, nodePrefix));
			}
			await unlinkBatch(node, keys, cluster);
		});
	}
}

/**
 * Like {@link scanAndUnlink}, but a matched key for which `keep(key)` is true is
 * handed to `onKept(node, key)` instead of being unlinked. Two passes over the
 * keyspace: the whole first pass (`onKept` on every kept key) completes before
 * ANY unlink in the second, so a "kept key acted on before its siblings are
 * deleted" invariant holds across the entire keyspace, not merely within one
 * SCAN batch.
 *
 * Replay `clear()` uses this to rotate (INCR) every topic's epoch key before
 * dropping its seq/buf state, rather than deleting the epoch and letting the
 * next publish recreate generation 1 - which would let a straddling client
 * silently miss a whole generation. `onKept` runs on the node that owns the
 * key, so the INCR is single-slot on Cluster.
 *
 * @param {import('ioredis').Redis | import('ioredis').Cluster} redis
 * @param {string} pattern
 * @param {(key: string) => boolean} keep
 * @param {(node: import('ioredis').Redis, key: string) => Promise<void> | void} onKept
 */
export async function scanUnlinkExcept(redis, pattern, keep, onKept) {
	const cluster = isCluster(redis);
	const outer = redis.options?.keyPrefix || '';
	const physicalPattern = escapeScanLiteral(outer) + pattern;
	// Pass 1: act on every kept key across the whole keyspace first.
	for (const node of await initialTargets(redis)) {
		await scanNodeBatches(node, physicalPattern, async (keys) => {
			for (const key of keys) {
				if (keep(withoutScanPrefix(key, outer))) await onKept(node, withoutScanPrefix(key, node.options?.keyPrefix || ''));
			}
		});
	}
	// Pass 2: unlink everything except the kept keys (same batching as scanAndUnlink).
	for (const node of scanTargets(redis)) {
		await scanNodeBatches(node, physicalPattern, async (keys) => {
			const drop = keys.filter(key => !keep(withoutScanPrefix(key, outer)))
				.map(key => withoutScanPrefix(key, node.options?.keyPrefix || ''));
			if (drop.length === 0) return;
			await unlinkBatch(node, drop, cluster);
		});
	}
}
