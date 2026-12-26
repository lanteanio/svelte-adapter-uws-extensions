import type { RedisClient, RedisClusterClient } from './index.js';
import type { MetricsRegistry } from '../prometheus/index.js';
import type { CircuitBreaker } from '../shared/breaker.js';

export interface UpgradeBudget {
	/** Upgrades permitted per IP per minute in this posture. Must be a positive integer. */
	perMinute: number;
	/** Auto-ban duration in ms once the budget is spent. 0 = no ban. */
	blockDuration?: number;
}

export interface UpgradeBucketOptions {
	/** Default budget when posture is 'normal'. Must be a positive integer. */
	perMinute: number;
	/** Default auto-ban duration in ms once a budget is spent. 0 = no ban. @default 0 */
	blockDuration?: number;
	/** Budget override for the 'elevated' posture. Inherits 'normal' when omitted. */
	elevated?: UpgradeBudget;
	/** Budget override for the 'siege' posture. Inherits the resolved 'elevated' when omitted. */
	siege?: UpgradeBudget;
	/**
	 * Tuning for the fleet-wide emergency scale reader (the same shared
	 * factor the application rate limiter honors also scales upgrade
	 * admission). @default { refreshMs: 1000 }
	 */
	emergency?: { refreshMs?: number };
	/** Fail-open circuit breaker wrapping the Redis call. */
	breaker?: CircuitBreaker;
	/** Prometheus metrics registry. */
	metrics?: MetricsRegistry;
}

export interface LocalUpgradeBucketOptions extends UpgradeBucketOptions {
	/** Hard ceiling on the IP map. Eviction protects bans and spent windows; new IPs can be refused at capacity. @default 100000 */
	maxEntries?: number;
}

export interface UpgradeBucket {
	/**
	 * Decide whether to admit an upgrade from `ip` under the given posture string.
	 * An IPv6 address counts as its /64 network (6to4: /48).
	 * Returns `true` to admit, `false` to reject. The Redis variant fails OPEN
	 * (admits) if the backend is unavailable.
	 */
	admit(ip: string, posture?: string): Promise<boolean>;
	/** Clear the bucket for one IP; an IPv6 address clears its network's. */
	reset(ip: string): Promise<void>;
	/** Reset all per-IP state. The Redis variant rejects if any master cannot be cleared. */
	clear(): Promise<void>;
}

/**
 * Create a Redis-backed per-IP upgrade-admission bucket. Reuses the application
 * rate limiter's atomic fixed-window script; fails open through the breaker.
 */
export function createUpgradeBucket(client: RedisClient | RedisClusterClient, options: UpgradeBucketOptions): UpgradeBucket;

/**
 * Create a local (no-Redis) per-IP upgrade-admission bucket with a hard size cap
 * and LRU eviction of buckets with spare tokens. For deployments without Redis or as an in-process floor.
 */
export function createLocalUpgradeBucket(options: LocalUpgradeBucketOptions): UpgradeBucket;
