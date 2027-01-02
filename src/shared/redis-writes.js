/**
 * How many system calls the commands of a connection take. ioredis writes each
 * command to the socket by itself, which costs more than all the rest of it.
 *
 * @module svelte-adapter-uws-extensions/shared/redis-writes
 */

const SEEN = Symbol('seen');

/**
 * Lets the commands of one turn leave in one write.
 *
 * The first command of a turn is still written at once, so that one alone is
 * never later than before. The socket holds back the others until the turn is
 * over and then writes them together, in order. A command that finds the
 * connection idle does not even start a turn.
 *
 * @returns {(redis: any, pipeline: any) => void} called before each command
 */
export function turnWriter() {
	/** @type {any} */
	let socket = null;
	let held = false;
	function end() {
		const written = socket;
		socket = null;
		if (!held) return;
		held = false;
		written.uncork();
	}
	return (redis, pipeline) => {
		if (redis.commandQueue.length === 0) return;
		// A pipeline writes once, after its last command.
		if (pipeline?.isPipeline) {
			if (pipeline[SEEN]) return;
			pipeline[SEEN] = true;
		}
		const { stream } = redis;
		// Held already, by this turn or by inOneWrite().
		if (stream.writableCorked > 0) return;
		if (socket === null) {
			socket = stream;
			process.nextTick(end);
		} else if (!held && socket === stream) {
			held = true;
			stream.cork();
		}
	};
}

/**
 * Send commands that belong together in one write, without waiting for the end
 * of the turn. They still go one after the other and Redis runs them in that
 * order. Only for commands of one connection, so a Cluster sends them as usual.
 *
 * @template T
 * @param {any} redis
 * @param {() => T} send
 * @returns {T}
 */
export function inOneWrite(redis, send) {
	const stream = redis.status === 'ready' ? redis.stream : undefined;
	if (typeof stream?.cork !== 'function') return send();
	stream.cork();
	try { return send(); }
	finally { stream.uncork(); }
}
