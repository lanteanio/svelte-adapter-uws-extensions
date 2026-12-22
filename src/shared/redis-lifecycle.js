/**
 * How a Redis client ends: the stores finish what they still owe, QUIT waits
 * for the commands in front of it, then the connection closes for good.
 *
 * Each connection has one record. It is a property of the connection, so a
 * second copy of this package in a server bundle and a wrapper around the
 * client find it as well.
 */
import { isCluster } from './cluster.js';
import { ConnectionError } from './errors.js';
import { closeCluster, closeConnection, keepClusterEnded } from './redis-subscriber.js';
import { clearTimer, setImmediateTimer, setTimer } from './runtime.js';
import { REDIS_LIFECYCLE } from './script-write.js';

// quit() takes no longer than this, whatever Redis or a blocking command does.
// The adapter allows 30 seconds by default for all of its shutdown.
const QUIT_LIMIT_MS = 5000;

function recordOf(redis) {
	if (!redis[REDIS_LIFECYCLE]) {
		const writers = new Set();
		Object.defineProperty(redis, REDIS_LIFECYCLE, { value: {
			// Work that quit() of our client finishes first, null without such a client.
			owed: null,
			// connectionEpoch that quit() or disconnect() ended, -1 before that and
			// null as long as no replay store asks.
			epoch: null,
			writers,
			stopWriters() {
				for (const stop of writers) stop();
			}
		} });
	}
	return redis[REDIS_LIFECYCLE];
}

// QUIT may be acknowledged long before FIN. Conversely, manuallyClosing
// can still be set on a new socket after disconnect() on an ended client.
// Track explicit shutdown against the driver's connection attempt so the
// next write can decide synchronously, including during connect().
export function trackWriteShutdown(redis) {
	if (typeof redis?.connectionEpoch !== 'number') return;
	const record = recordOf(redis);
	if (record.epoch !== null) return;
	record.epoch = -1;
	const cluster = isCluster(redis);
	for (const method of ['quit', 'disconnect']) {
		const original = redis[method];
		if (typeof original !== 'function') continue;
		redis[method] = function (...args) {
			// disconnect(true) requests a reconnect, including on failover.
			if (method === 'disconnect' && args[0]) return original.apply(this, args);
			const epoch = this.connectionEpoch;
			record.epoch = epoch;
			record.stopWriters();
			if (cluster) return closeCluster(this, () => original.apply(this, args));
			const result = original.apply(this, args);
			if (method === 'quit') result.catch(error => {
				// An ACL can refuse QUIT on a still usable connection.
				if (error?.name === 'ReplyError' && record.epoch === epoch) record.epoch = -1;
			});
			return result;
		};
	}
}

export function watchWriterShutdown(redis, stop) {
	trackWriteShutdown(redis);
	const record = redis[REDIS_LIFECYCLE];
	if (typeof record?.epoch !== 'number') {
		redis.once?.('end', stop);
		return () => redis.removeListener?.('end', stop);
	}
	if (!record.writers.size) redis.once('end', record.stopWriters);
	record.writers.add(stop);
	return () => {
		record.writers.delete(stop);
		if (!record.writers.size) redis.removeListener('end', record.stopWriters);
	};
}

/** Let stores register work for the quit() of this connection's client. */
export function trackOwedWork(redis) {
	recordOf(redis).owed ??= new Set();
}

/**
 * Have quit() call `finish` and wait for it before it closes the connection.
 * Call the returned function once the work is done, whoever did it. A
 * connection the application opened itself has no such quit().
 *
 * @param {any} redis
 * @param {() => Promise<unknown>} finish
 * @returns {() => void}
 */
export function beforeQuit(redis, finish) {
	const owed = redis[REDIS_LIFECYCLE]?.owed;
	owed?.add(finish);
	return () => { owed?.delete(finish); };
}

/** End all connections of a client within one time limit. */
export async function quitConnections(connections) {
	let limit;
	const expired = new Promise((resolve) => { limit = setTimer(resolve, QUIT_LIMIT_MS, true); });
	await Promise.allSettled(connections.map((conn) => quitConnection(conn, expired)));
	clearTimer(limit);
}

async function quitConnection(conn, expired) {
	const { owed } = recordOf(conn);
	// An automatic pipeline that is still open goes out a turn later, or after
	// the reply to the one before it. QUIT would overtake it.
	let work = Array.from(conn._autoPipelines?.values() ?? [], (open) => open.promise);
	// Called from a listener of a starting Cluster, ioredis first has to finish
	// that step, which would otherwise undo the shutdown.
	if (isCluster(conn)) await new Promise((resolve) => setImmediateTimer(resolve));
	// Finishing one thing can start another, so look again after each wait.
	// Nothing can be added between the last look and QUIT.
	let late = false;
	while (!late) {
		for (const finish of owed) work.push(finish());
		// Without a ready socket there is nothing to wait for: closing the
		// connection below rejects what is queued on it.
		if (work.length === 0 || conn.status !== 'ready') break;
		late = await Promise.race([Promise.allSettled(work).then(() => false), expired]);
		work = [];
	}
	if (isCluster(conn)) return quitCluster(conn, expired);
	// A connection without a ready socket cannot drain through QUIT.
	if (conn.status === 'ready') {
		// The socket can close after this check but before QUIT is written.
		// Never reconnect just to replay the work ahead of a queued QUIT.
		const stopRetry = () => closeConnection(conn);
		conn.once('reconnecting', stopRetry);
		try { await Promise.race([conn.quit(), expired]); }
		catch { /* closed below */ }
		finally { conn.removeListener('reconnecting', stopRetry); }
	}
	// QUIT may resolve before the peer's FIN arrives. Make the retiring socket
	// unwritable before returning to the caller, cancel the next attempt of a
	// connection between two and reject its queue.
	closeConnection(conn);
}

async function quitCluster(cluster, expired) {
	keepClusterEnded(cluster);
	const ended = new Promise((resolve) => cluster.once('end', resolve));
	const nodes = cluster.nodes();
	if (cluster.status === 'ready') {
		// First the Cluster. While it is ready, ioredis sends the commands of a
		// closed node again.
		cluster.quit().catch(() => {});
		for (const node of nodes) if (node.status !== 'ready') closeConnection(node);
	}
	if (cluster.status === 'disconnecting' && nodes.length > 0) await Promise.race([ended, expired]);
	if (cluster.status !== 'end') {
		closeConnection(cluster);
		for (const node of nodes) closeConnection(node);
		// Do not wait for the sockets, or for a pool that is empty already.
		if (cluster.status !== 'end') cluster.emit('close');
		if (cluster.status !== 'end') cluster.handleCloseEvent();
		await ended;
	}
	stopSlotRefresh(cluster);
	cluster.invokeReadyDelayedCallbacks(new ConnectionError('redis', 'client is shut down'));
}

// ioredis schedules the next periodic slot refresh when one finishes, also
// after the Cluster ended, and that timer keeps the process alive.
export function stopSlotRefresh(cluster) {
	const stop = () => { if (cluster.status !== 'ready') cluster.clearNodesRefreshInterval(); };
	stop();
	if (cluster.isRefreshing) cluster.refreshSlotsCache(stop);
}
