/**
 * Per-socket rate limiter for wire snapshot requests (`presence-snapshot`,
 * `cursor-snapshot`).
 *
 * Pairs a per-(ws, topic) cooldown with a burst-capable per-socket token bucket:
 *   - A reconnect burst across many distinct topics (e.g. a 100-board gallery)
 *     passes immediately within the socket's burst allowance.
 *   - Rapid repeat polls for the same (ws, topic) inside the cooldown window
 *     are dropped before hitting Redis.
 *   - Flooding beyond the per-socket burst across distinct topics is throttled
 *     by the token bucket and recovers as tokens refill.
 *
 * State lives in a WeakMap keyed by `ws` with a bounded per-socket topic map so
 * disconnected sockets and arbitrary topic floods cannot leak memory.
 *
 * @module svelte-adapter-uws-extensions/shared/snapshot-rate-limit
 */

import { monotonicNow } from './runtime.js';

export const DEFAULT_SNAPSHOT_COOLDOWN_MS = 250;
export const DEFAULT_SNAPSHOT_BURST = 240;
export const DEFAULT_SNAPSHOT_REFILL_PER_SEC = 40;
const MIN_TRACKED_TOPICS = 512;
const MAX_TRACKED_TOPICS = 4096;

export const SNAPSHOT_RATE_LIMIT_KEYS = new Set(['cooldownMs', 'burst', 'refillPerSec']);

/**
 * @typedef {{ cooldownMs: number, burst: number, refillPerSec: number }} SnapshotRateLimitConfig
 */

/**
 * Resolve and validate the `snapshotRateLimit` option.
 *
 * @param {string} label - Factory error prefix (e.g. `'redis presence'`).
 * @param {boolean | { cooldownMs?: number, burst?: number, refillPerSec?: number } | undefined} opt
 * @returns {SnapshotRateLimitConfig | null}
 */
export function resolveSnapshotRateLimit(label, opt) {
	if (opt === false) return null;
	if (opt === undefined || opt === true) {
		return Object.freeze({
			cooldownMs: DEFAULT_SNAPSHOT_COOLDOWN_MS,
			burst: DEFAULT_SNAPSHOT_BURST,
			refillPerSec: DEFAULT_SNAPSHOT_REFILL_PER_SEC
		});
	}
	if (typeof opt !== 'object' || opt === null || Array.isArray(opt)) {
		throw new Error(`${label}: snapshotRateLimit must be true, false, or { cooldownMs?, burst?, refillPerSec? }`);
	}
	const cooldownMs = opt.cooldownMs ?? DEFAULT_SNAPSHOT_COOLDOWN_MS;
	if (typeof cooldownMs !== 'number' || !Number.isFinite(cooldownMs) || cooldownMs < 0) {
		throw new Error(`${label}: snapshotRateLimit.cooldownMs must be a non-negative number (ms)`);
	}
	const burst = opt.burst ?? DEFAULT_SNAPSHOT_BURST;
	if (!Number.isInteger(burst) || burst < 1) {
		throw new Error(`${label}: snapshotRateLimit.burst must be a positive integer`);
	}
	const refillPerSec = opt.refillPerSec ?? DEFAULT_SNAPSHOT_REFILL_PER_SEC;
	if (typeof refillPerSec !== 'number' || !Number.isFinite(refillPerSec) || refillPerSec <= 0) {
		throw new Error(`${label}: snapshotRateLimit.refillPerSec must be a positive number`);
	}
	return Object.freeze({ cooldownMs, burst, refillPerSec });
}

/**
 * Build a per-socket snapshot admission predicate.
 *
 * @param {SnapshotRateLimitConfig | null} config
 * @returns {(ws: any, topic: string) => boolean}
 */
export function createSnapshotRateLimiter(config) {
	if (!config) return () => true;
	const { cooldownMs, burst, refillPerSec } = config;
	const maxTrackedTopics = Math.min(Math.max(burst * 2, MIN_TRACKED_TOPICS), MAX_TRACKED_TOPICS);
	/** @type {WeakMap<object, { tokens: number, lastRefill: number, topics: Map<string, number> }>} */
	const buckets = new WeakMap();

	return function allowSnapshot(ws, topic) {
		if (ws == null || (typeof ws !== 'object' && typeof ws !== 'function')) return true;
		const now = monotonicNow();
		let state = buckets.get(ws);
		if (!state) {
			state = { tokens: burst, lastRefill: now, topics: new Map() };
			buckets.set(ws, state);
		}
		if (cooldownMs > 0) {
			const last = state.topics.get(topic);
			if (last !== undefined && now >= last && now - last < cooldownMs) return false;
		}
		const elapsed = now - state.lastRefill;
		if (elapsed > 0) {
			state.tokens = Math.min(burst, state.tokens + (elapsed * refillPerSec) / 1000);
			state.lastRefill = now;
		}
		if (state.tokens < 1) return false;
		state.tokens -= 1;
		if (cooldownMs > 0) {
			if (state.topics.has(topic)) {
				state.topics.delete(topic);
			} else if (state.topics.size >= maxTrackedTopics) {
				for (const [k, ts] of state.topics) {
					if (now < ts || now - ts >= cooldownMs) state.topics.delete(k);
					else break;
				}
				while (state.topics.size >= maxTrackedTopics) {
					const oldest = state.topics.keys().next().value;
					state.topics.delete(oldest);
				}
			}
			state.topics.set(topic, now);
		}
		return true;
	};
}
