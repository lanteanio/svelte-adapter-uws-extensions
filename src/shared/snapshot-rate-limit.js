/**
 * Rate limit for the snapshot requests of a client store (`presence-snapshot`
 * and `cursor-snapshot`), one per tracker.
 *
 * Every socket has a token bucket, so a reconnect to many rooms loads them at
 * once, and every room a cooldown. A remounted store needs a new snapshot even
 * when its socket is still open, so a request inside the cooldown waits for it
 * instead of being dropped, and one waiting request per room is enough.
 *
 * @module svelte-adapter-uws-extensions/shared/snapshot-rate-limit
 */

import { MAX_TIMER_INTERVAL_MS, timerCeiling } from './options.js';
import { clearTimer, monotonicNow, setTimer } from './runtime.js';

export const SNAPSHOT_RATE_LIMIT_KEYS = new Set(['cooldownMs', 'burst', 'refillPerSec']);

/**
 * @typedef {{
 *   request(ws: any, topic: string, shared?: boolean): false | Promise<boolean> | undefined,
 *   waiting(ws: any, topic: string): Record<string, any> | undefined,
 *   cancel(ws: any, topic: string): void,
 *   unserved(ws: any, topic: string): void,
 *   close(ws: any): void,
 *   clear(): void
 * }} SnapshotRateLimit
 */

/**
 * Validate the `snapshotRateLimit` option and build its limiter.
 *
 * @param {string} label - Factory error prefix (e.g. `'redis presence'`).
 * @param {boolean | { cooldownMs?: number, burst?: number, refillPerSec?: number }} [option]
 * @param {number} [minBurst] - The burst is never smaller than this.
 * @returns {SnapshotRateLimit | null} null when the option is `false`
 */
export function createSnapshotRateLimit(label, option, minBurst = 1) {
	if (option === false) return null;
	if (option !== undefined && option !== true && (!option || typeof option !== 'object' || Array.isArray(option))) {
		throw new Error(`${label}: snapshotRateLimit must be a boolean or an object`);
	}
	const settings = option === true ? undefined : option;
	const cooldownMs = settings?.cooldownMs ?? 250;
	let burst = settings?.burst ?? 240;
	const refillPerSec = settings?.refillPerSec ?? 40;
	if (!Number.isFinite(cooldownMs) || cooldownMs < 0) throw new Error(`${label}: snapshotRateLimit.cooldownMs must be a non-negative finite number`);
	timerCeiling()(`${label}: snapshotRateLimit.cooldownMs`, cooldownMs);
	if (!Number.isSafeInteger(burst) || burst < 1) throw new Error(`${label}: snapshotRateLimit.burst must be a positive integer`);
	burst = Math.max(burst, minBurst);
	if (!Number.isFinite(refillPerSec) || refillPerSec <= 0) throw new Error(`${label}: snapshotRateLimit.refillPerSec must be a positive number`);

	const capacity = Math.min(4096, Math.max(512, burst * 2));
	let sockets = new WeakMap();
	const scheduled = new Set();

	function delay(bucket, topic, now) {
		const elapsed = now - bucket.at;
		bucket.tokens = Math.min(burst, bucket.tokens + elapsed * refillPerSec / 1000);
		bucket.at = now;
		// Insertion order is expiry order. A full table can reuse the
		// oldest slot only once its cooldown has elapsed.
		const until = bucket.topics.get(topic) ?? (bucket.topics.size === capacity ? bucket.topics.values().next().value : 0);
		const wait = Math.max((1 - bucket.tokens) * 1000 / refillPerSec, until - now);
		if (wait > 0) return wait;
		bucket.tokens--;
		if (cooldownMs) {
			bucket.topics.delete(topic);
			if (bucket.topics.size === capacity) bucket.topics.delete(bucket.topics.keys().next().value);
			bucket.topics.set(topic, now + cooldownMs);
		}
		return 0;
	}

	function schedule(bucket, now, wait) {
		const ms = Math.min(MAX_TIMER_INTERVAL_MS, Math.ceil(wait));
		if (bucket.timer !== null) {
			if (bucket.deadline <= now + ms) return;
			clearTimer(bucket.timer);
		}
		bucket.deadline = now + ms;
		bucket.timer = setTimer(drain, ms, bucket);
		bucket.timer?.unref?.();
		scheduled.add(bucket);
	}

	function drain(bucket) {
		bucket.timer = null;
		scheduled.delete(bucket);
		const now = monotonicNow();
		for (const [topic, { resolve }] of bucket.waiting) {
			const wait = delay(bucket, topic, now);
			if (wait > 0) schedule(bucket, now, wait);
			else {
				bucket.waiting.delete(topic);
				resolve(true);
			}
			// No other topic can run before the next token.
			if (bucket.tokens < 1 && bucket.waiting.size) {
				schedule(bucket, now, (1 - bucket.tokens) * 1000 / refillPerSec);
				break;
			}
		}
	}

	function cancel(bucket) {
		if (!scheduled.delete(bucket)) return;
		clearTimer(bucket.timer);
		bucket.timer = null;
		for (const { resolve } of bucket.waiting.values()) resolve(false);
		bucket.waiting.clear();
	}

	return {
		/**
		 * Nothing when the request can run now, a promise when it has to wait
		 * for its turn, or false when too many topics wait on this socket. The
		 * promise answers false once a newer request or a close replaced it.
		 * With `shared`, all requests that wait for one topic take the same turn,
		 * for a caller who has to answer each of them.
		 */
		request(ws, topic, shared = false) {
			const now = monotonicNow();
			let bucket = sockets.get(ws);
			if (!bucket) {
				bucket = { tokens: burst, at: now, topics: new Map(), waiting: new Map(), timer: null, deadline: 0 };
				sockets.set(ws, bucket);
			}
			// A store can unsubscribe and subscribe again while waiting.
			// Keep the newest subscription check at the original deadline.
			const previous = bucket.waiting.get(topic);
			if (previous && shared) return previous.promise;
			if (!previous) {
				const wait = delay(bucket, topic, now);
				if (!wait) return;
				if (bucket.waiting.size === capacity) return false;
				schedule(bucket, now, wait);
			}
			const turn = Promise.withResolvers();
			bucket.waiting.set(topic, turn);
			previous?.resolve(false);
			return turn.promise;
		},
		/**
		 * The turn that is waited for on one topic, or undefined. It is gone as soon
		 * as it comes or is cancelled, with whatever the caller has noted on it.
		 */
		waiting(ws, topic) {
			return sockets.get(ws)?.waiting.get(topic);
		},
		/** Drop the waiting request for one topic; the others keep their turn. */
		cancel(ws, topic) {
			const bucket = sockets.get(ws);
			const turn = bucket?.waiting.get(topic);
			if (!turn) return;
			if (bucket.waiting.size === 1) return cancel(bucket);
			bucket.waiting.delete(topic);
			turn.resolve(false);
		},
		/**
		 * A request that could run did not send anything, so its topic has
		 * nothing to cool down from. The token stays spent, which bounds them.
		 */
		unserved(ws, topic) {
			const bucket = sockets.get(ws);
			if (bucket?.topics.delete(topic) && bucket.waiting.has(topic)) schedule(bucket, monotonicNow(), 0);
		},
		close(ws) {
			const bucket = sockets.get(ws);
			if (bucket) cancel(bucket);
			sockets.delete(ws);
		},
		clear() {
			for (const bucket of scheduled) cancel(bucket);
			sockets = new WeakMap();
		}
	};
}
