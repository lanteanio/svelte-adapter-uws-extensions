/**
 * The `socketTimeout` of ioredis with one timer for each connection.
 *
 * ioredis makes a timer and a `data` listener for every answer it waits for
 * and drops both when the answer arrives, so a command that is alone in flight
 * pays for a pair of its own. Here the listener stays with the socket and the
 * timer stays armed. It can be early, never late: when it fires before the
 * deadline of the answer that is missing then, it is set to that one.
 *
 * @module svelte-adapter-uws-extensions/shared/redis-socket-deadline
 */
import { clearTimer, monotonicNow, setTimer } from './runtime.js';

/** @type {WeakMap<object, () => void>} */
const stops = new WeakMap();

/**
 * Keeps the meaning of `socketTimeoutTimer`: undefined while the connection
 * waits for nothing, which is when ioredis calls `setSocketTimeout` for the
 * next command it writes.
 *
 * @param {any} conn - an ioredis connection
 */
export function shareSocketDeadline(conn) {
	if (typeof conn.setSocketTimeout !== 'function' || stops.has(conn)) return;
	/** @type {any} */
	let timer = null;
	let due = Infinity;
	let deadline = 0;
	/** @type {any} */
	let watched = null;

	function arm() {
		if (timer !== null) clearTimer(timer);
		due = deadline;
		timer = setTimer(expire, Math.max(0, due - monotonicNow()));
	}
	function wait() {
		const ms = conn.options.socketTimeout;
		if (!Number.isFinite(ms)) return rest();
		deadline = monotonicNow() + ms;
		if (deadline < due) arm();
		conn.socketTimeoutTimer = timer;
	}
	// A connection that waits for nothing does not hold the process open.
	function rest() {
		conn.socketTimeoutTimer = undefined;
		timer?.unref?.();
	}
	function expire() {
		timer = null;
		due = Infinity;
		if (conn.socketTimeoutTimer === undefined) return;
		if (deadline > monotonicNow()) {
			arm();
			conn.socketTimeoutTimer = timer;
			return;
		}
		conn.stream.destroy(new Error(`Socket timeout. Expecting data, but didn't receive any in ${conn.options.socketTimeout}ms.`));
		conn.socketTimeoutTimer = undefined;
	}
	function watch(stream) {
		watched = stream;
		// The reply parser puts its own listener first, so the queue is up to
		// date here.
		stream.on('data', () => {
			if (conn.socketTimeoutTimer === undefined || conn.stream !== stream) return;
			if (conn.commandQueue.length > 0) wait();
			else rest();
		});
	}
	conn.setSocketTimeout = function () {
		if (watched !== conn.stream) watch(conn.stream);
		timer?.ref?.();
		wait();
	};
	stops.set(conn, () => {
		if (timer !== null) clearTimer(timer);
		timer = null;
		due = Infinity;
		conn.socketTimeoutTimer = undefined;
	});
}

/**
 * ioredis clears this timer on the next data event. A socket destroyed with an
 * unanswered command can never deliver that event.
 *
 * @param {any} conn - an ioredis connection
 */
export function clearSocketTimeout(conn) {
	const stop = stops.get(conn);
	if (stop) return stop();
	if (conn.socketTimeoutTimer === undefined) return;
	clearTimer(conn.socketTimeoutTimer);
	conn.socketTimeoutTimer = undefined;
}
