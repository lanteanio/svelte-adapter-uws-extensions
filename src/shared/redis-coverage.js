import { isCluster, keySlot, firstCommandError } from './cluster.js';
import { guardRedisConnection, reportRedisErrors } from './redis-connection.js';
import { setTimer, clearTimer } from './runtime.js';

const MAX_ATTEMPTS = 8;
const COMMAND_TIMEOUT_MS = 1_000;

// Redis before 7 has no conditional PEXPIRE. WATCH must use a dedicated
// connection: other stores and transactions must never share its watch state.
// Pin Cluster work to one master, so MOVED/ASK fails instead of silently
// running EXEC on a connection that never watched the key.
export async function renewCoverageWithoutGT(client, key, value, ttl) {
	const redis = client.redis;
	let node = redis;
	if (isCluster(redis)) {
		const owner = redis.slots?.[keySlot((redis.options?.keyPrefix || '') + key)]?.[0];
		node = redis.nodes('master').find(candidate => candidate.options.host + ':' + candidate.options.port === owner);
		if (!node) throw new Error('session: coverage owner unavailable');
	}
	const options = {
		lazyConnect: true, enableReadyCheck: false, enableOfflineQueue: false,
		retryStrategy: null, reconnectOnError: null, autoResendUnfulfilledCommands: false,
		maxRetriesPerRequest: 0, connectTimeout: COMMAND_TIMEOUT_MS, commandTimeout: COMMAND_TIMEOUT_MS,
		sentinelRetryStrategy: null, sentinelReconnectStrategy: null,
		sentinelCommandTimeout: COMMAND_TIMEOUT_MS, failoverDetector: false, updateSentinels: false
	};
	// Cluster prefixes commands before routing; its node connections do not
	// inherit that prefix. Preserve the exact key on the pinned connection.
	if (isCluster(redis)) options.keyPrefix = redis.options?.keyPrefix || '';
	const connection = node === redis ? client.duplicate(options) : node.duplicate(options);
	const stop = () => { connection.disconnect(); };
	guardRedisConnection(connection, true);
	reportRedisErrors(connection);
	redis.on?.('end', stop);
	let connecting;
	try {
		// connectTimeout bounds a TCP attempt, not Sentinel discovery or an
		// inherited connector. Bound the whole admission and its inner reads.
		await Promise.race([connection.connect(), new Promise((_, reject) => {
			connecting = setTimer(() => {
				connection.disconnect();
				reject(new Error('session: coverage connection timed out'));
			}, COMMAND_TIMEOUT_MS);
		})]);
		clearTimer(connecting);
		connecting = null;
		for (let attempt = 0; attempt < MAX_ATTEMPTS; attempt++) {
			await connection.watch(key);
			const left = Number(await connection.pttl(key));
			// A persistent marker already covers every lifetime. Reading a longer
			// TTL needs no write, and disconnect below clears the watch.
			if (left === -1 || left >= ttl) return;
			const transaction = connection.multi();
			if (left === -2) transaction.set(key, value, 'NX', 'PX', ttl);
			else transaction.pexpire(key, ttl);
			const replies = await transaction.exec();
			if (replies === null) continue;
			const error = firstCommandError(replies);
			if (error) throw error;
			if (replies?.[0]?.[1] === 'OK' || replies?.[0]?.[1] === 1) return;
		}
		throw new Error('session: coverage renewal contention');
	} finally {
		clearTimer(connecting);
		redis.removeListener?.('end', stop);
		connection.disconnect();
	}
}
