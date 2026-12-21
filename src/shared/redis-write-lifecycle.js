import { isCluster } from './cluster.js';
import { closeCluster } from './redis-subscriber.js';
import { WRITE_SHUTDOWN } from './script-write.js';

// QUIT may be acknowledged long before FIN. Conversely, manuallyClosing
// can still be set on a new socket after disconnect() on an ended client.
// Track explicit shutdown against the driver's connection attempt so the
// next write can decide synchronously, including during connect().
export function trackWriteShutdown(redis) {
	if (redis?.[WRITE_SHUTDOWN] || typeof redis?.connectionEpoch !== 'number') return;
	const writers = new Set();
	const state = {
		epoch: -1, writers,
		stopWriters() {
			for (const stop of writers) stop();
		}
	};
	Object.defineProperty(redis, WRITE_SHUTDOWN, { value: state });
	const cluster = isCluster(redis);
	for (const method of ['quit', 'disconnect']) {
		const original = redis[method];
		if (typeof original !== 'function') continue;
		redis[method] = function (...args) {
			// disconnect(true) requests a reconnect, including on failover.
			if (method === 'disconnect' && args[0]) return original.apply(this, args);
			const epoch = this.connectionEpoch;
			state.epoch = epoch;
			state.stopWriters();
			if (cluster) return closeCluster(this, () => original.apply(this, args));
			const result = original.apply(this, args);
			if (method === 'quit') result.catch(error => {
				// An ACL can refuse QUIT on a still usable connection.
				if (error?.name === 'ReplyError' && state.epoch === epoch) state.epoch = -1;
			});
			return result;
		};
	}
}

export function watchWriterShutdown(redis, stop) {
	trackWriteShutdown(redis);
	const state = redis[WRITE_SHUTDOWN];
	if (!state) {
		redis.once?.('end', stop);
		return () => redis.removeListener?.('end', stop);
	}
	if (!state.writers.size) redis.once('end', state.stopWriters);
	state.writers.add(stop);
	return () => {
		state.writers.delete(stop);
		if (!state.writers.size) redis.removeListener('end', state.stopWriters);
	};
}
