/**
 * A dead-letter capture settles within a bounded time. svelte-realtime holds
 * one of its capture slots until `add` settles, so a write that never answers
 * would keep that slot until the process restarts. The deadline also guards
 * every step of a capture: once it passed, `assertOpen` throws, so a capture
 * that waited out its deadline starts no further write. A capture whose write
 * committed reports that with `commit(outcome)`: from then on the deadline
 * resolves that outcome instead of rejecting, so work that follows the commit
 * (a retention pass) can delay the answer up to the deadline but never turn
 * a stored capture into a timeout.
 *
 * @module svelte-adapter-uws-extensions/shared/dead-letter-writes
 */

import { monotonicNow, setTimer, clearTimer } from './runtime.js';
import { TimeoutError } from './errors.js';

export const DEAD_LETTER_WRITE_MS = 5000;

/**
 * Run one capture under the deadline.
 *
 * @template T
 * @param {string} service - Error prefix, e.g. 'redis dead-letter'.
 * @param {(assertOpen: () => void, commit: (outcome: T) => void) => Promise<T>} operation
 * @returns {Promise<T>}
 */
export function boundedDeadLetterWrite(service, operation) {
	const expires = monotonicNow() + DEAD_LETTER_WRITE_MS;
	const timeout = () => new TimeoutError(service, 'add', DEAD_LETTER_WRITE_MS);
	const assertOpen = () => {
		if (monotonicNow() >= expires) throw timeout();
	};
	let committed = false;
	let outcome;
	const commit = (value) => { committed = true; outcome = value; };
	let timer;
	const deadline = new Promise((resolve, reject) => {
		timer = setTimer(() => (committed ? resolve(outcome) : reject(timeout())), DEAD_LETTER_WRITE_MS);
		timer?.unref?.();
	});
	const work = Promise.resolve().then(() => operation(assertOpen, commit));
	// A capture that loses the race still settles later; its outcome is moot.
	work.catch(() => {});
	return Promise.race([work, deadline]).finally(() => clearTimer(timer));
}
