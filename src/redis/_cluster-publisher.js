import { operationError } from '../shared/errors.js';
import { clearTimer, monotonicNow, setTimer } from '../shared/runtime.js';

const unavailable = () => operationError('REDIS_CLUSTER_PUBLISHER_UNAVAILABLE', 'No ready Redis Cluster publisher');
const starting = connection => connection.status === 'wait' || connection.status === 'connecting' || connection.status === 'connect';
const deactivated = () => operationError('BUS_DEACTIVATED', 'Redis publisher deactivated during startup');

function deadlineFor(options, enqueued, deadline) {
	for (const ms of [options?.commandTimeout, options?.connectTimeout]) {
		if (Number.isFinite(ms) && ms > 0) deadline = Math.min(deadline, enqueued + ms);
	}
	return deadline;
}

// A fail-fast call still starts a dormant driver, just as a native command
// would. Only the handshake belongs to the driver; the refused frame is gone.
function startLazy(connection, onReady) {
	if (connection?.status === 'wait') connection.connect().then(onReady, () => {});
}

// No application command enters a driver's offline queue during startup.
function waitForReady(connection, deadline, signal) {
	return new Promise((resolve, reject) => {
		const remaining = deadline - monotonicNow();
		if (signal.aborted) { reject(deactivated()); return; }
		if (remaining <= 0 || !starting(connection)) { reject(unavailable()); return; }
		let timer;
		const finish = error => {
			clearTimer(timer);
			connection.removeListener('ready', ready);
			connection.removeListener('close', failed);
			connection.removeListener('end', failed);
			signal.removeEventListener('abort', cancelled);
			if (error) reject(error);
			else resolve();
		};
		const ready = () => finish();
		const failed = () => finish(unavailable());
		const cancelled = () => finish(deactivated());
		connection.once('ready', ready);
		connection.once('close', failed);
		connection.once('end', failed);
		signal.addEventListener('abort', cancelled, { once: true });
		timer = setTimer(failed, remaining);
		timer?.unref?.();
		if (connection.status === 'wait') {
			try { connection.connect().catch(finish); }
			catch (error) { finish(error); }
		}
	});
}

// Use one physical master across chunks. A keyless Cluster pipeline can
// choose a different origin for each chunk and reorder remote publications.
export function createClusterPublisher(cluster, maxPendingMs) {
	let pinned;
	const waiting = new Set();

	function readyMaster(masters) {
		if (pinned?.status === 'ready' && masters.includes(pinned)) return pinned;
		const ready = masters.find(node => node.status === 'ready');
		if (ready) pinned = ready;
		return ready;
	}

	async function initialMaster(write, enqueued) {
		if (pinned) throw unavailable();
		// Native ConnectionPool forces physical enableOfflineQueue on even
		// when a caller explicitly disabled it through Cluster.redisOptions.
		const failFast = cluster.options?.enableOfflineQueue === false || cluster.options?.redisOptions?.enableOfflineQueue === false;
		let deadline = deadlineFor(cluster.options, enqueued, enqueued + maxPendingMs);
		deadline = deadlineFor(cluster.options?.redisOptions, enqueued, deadline);
		const controller = new AbortController();
		waiting.add(controller);
		try {
			// Until the first slot map is ready the driver can temporarily list
			// a startup replica among its masters.
			if (starting(cluster)) {
				if (failFast) {
					startLazy(cluster, () => {
						if (cluster.status !== 'ready') return;
						const masters = cluster.nodes('master');
						if (!masters.some(node => node.status === 'ready')) startLazy(masters.find(starting));
					});
					throw unavailable();
				}
				await waitForReady(cluster, deadline, controller.signal);
			}
			if (controller.signal.aborted) throw deactivated();
			if (cluster.status !== 'ready') throw unavailable();
			const masters = cluster.nodes('master');
			if (!masters.some(node => node.status === 'ready')) {
				const node = masters.find(starting);
				if (!node) throw unavailable();
				if (failFast || node.options?.enableOfflineQueue === false) { startLazy(node); throw unavailable(); }
				deadline = deadlineFor(node.options, enqueued, deadline);
				await waitForReady(node, deadline, controller.signal);
			}
			if (controller.signal.aborted) throw deactivated();
			if (cluster.status !== 'ready') throw unavailable();
			const publisher = readyMaster(cluster.nodes('master'));
			if (!publisher || monotonicNow() >= deadlineFor(publisher.options, enqueued, deadline)) throw unavailable();
			return write(publisher);
		} finally { waiting.delete(controller); }
	}

	return {
		submit(write, enqueued) {
			if (cluster.status === 'ready' || cluster.status === undefined) {
				const publisher = readyMaster(cluster.nodes('master'));
				if (publisher) return write(publisher);
			}
			return initialMaster(write, enqueued ?? monotonicNow());
		},
		cancel() {
			for (const controller of waiting) controller.abort();
			waiting.clear();
		}
	};
}
