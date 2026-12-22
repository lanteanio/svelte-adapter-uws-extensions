/**
 * Background releases for locks and idempotency slots.
 *
 * A reply lost to a dropped connection, or a release that fails during an
 * outage, leaves a key behind that nobody holds. Asking again frees it once
 * the server is back, long before its lifetime ends.
 *
 * Internal - not a package export.
 *
 * @module svelte-adapter-uws-extensions/shared/retry-release
 */

import { MAX_PENDING_RELEASES } from './caps.js';
import { monotonicNow, setTimer } from './runtime.js';

let pending = 0;

/**
 * Repeat an owner-checked delete until the server has answered once, whatever
 * the answer, until the key has expired by itself or until the client was
 * closed. The first attempt comes after 250 ms and the delay doubles up to 5
 * seconds. Nobody waits for it, and it neither asks the breaker nor reports
 * to it.
 *
 * The key and the token are arguments so that a waiting repeat does not keep
 * the caller's work in memory.
 *
 * @param {{ redis?: any, pool?: any }} client
 * @param {(key: string, token: string) => Promise<any>} release must compare the token
 * @param {string} key
 * @param {string} token
 * @param {number} ttlMs the longest time the key can still live
 */
export function retryRelease(client, release, key, token, ttlMs) {
	if (pending >= MAX_PENDING_RELEASES) return;
	pending++;
	const expiresAt = monotonicNow() + ttlMs;
	let delay = 250;
	function schedule() {
		const closed = client.redis?.status === 'end' || client.pool?.ended === true;
		if (closed || monotonicNow() + delay >= expiresAt) {
			pending--;
			return;
		}
		setTimer(attempt, delay)?.unref?.();
		delay = Math.min(delay * 2, 5000);
	}
	async function attempt() {
		try { await release(key, token); }
		catch { return schedule(); }
		pending--;
	}
	schedule();
}

/** Whether a command given to this client now can reach the server. */
export function isOnline(redis) {
	return redis.status === undefined || redis.status === 'ready';
}
