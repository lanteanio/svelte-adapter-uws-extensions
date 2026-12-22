import { ConnectionError } from '../shared/errors.js';
import { closeConnection, keepClusterEnded } from '../shared/redis-subscriber.js';
import { setImmediateTimer } from '../shared/runtime.js';
import { raceDeadline } from './_relay-queue.js';

// ioredis schedules the next periodic slot refresh when one finishes, also
// after the Cluster ended, and that timer keeps the process alive.
export function stopSlotRefresh(cluster) {
	const stop = () => { if (cluster.status !== 'ready') cluster.clearNodesRefreshInterval(); };
	stop();
	if (cluster.isRefreshing) cluster.refreshSlotsCache(stop);
}

/**
 * End an ioredis Cluster. Its nodes get five seconds to finish the
 * commands already sent, also after a quit() of the application.
 *
 * @param {any} cluster
 */
export async function quitCluster(cluster) {
	// Called from a listener of a starting Cluster, ioredis first has to finish
	// that step, which would otherwise undo the shutdown.
	await new Promise((resolve) => setImmediateTimer(resolve));
	keepClusterEnded(cluster);
	const ended = new Promise((resolve) => cluster.once('end', resolve));
	const nodes = cluster.nodes();
	if (cluster.status === 'ready') {
		// First the Cluster. While it is ready, ioredis sends the commands of a
		// closed node again.
		cluster.quit().catch(() => {});
		for (const node of nodes) if (node.status !== 'ready') closeConnection(node);
	}
	if (cluster.status === 'disconnecting' && nodes.length > 0) await raceDeadline(ended, 5000);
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
