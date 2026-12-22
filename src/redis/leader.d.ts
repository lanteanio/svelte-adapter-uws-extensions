import type { RedisClient, RedisClusterClient } from './index.js';
import type { MetricsRegistry } from '../prometheus/index.js';
import type { BreakerObserver, CircuitBreaker } from '../shared/breaker.js';

export interface LeaderOptions<B extends BreakerObserver = CircuitBreaker> {
	/**
	 * Redis key for the lease (prefixed by the client's `keyPrefix`).
	 * @default 'leader'
	 */
	key?: string;
	/**
	 * This worker's identity. Override only if you want a stable
	 * identity for diagnostics; correctness does not depend on it.
	 * @default randomBytes(8).toString('hex')
	 */
	instanceId?: string;
	/**
	 * TTL on the lease in milliseconds. After a crash no worker leads
	 * for up to `leaseMs + renewMs`.
	 * @default 30000
	 */
	leaseMs?: number;
	/**
	 * Renewal interval in milliseconds. Must be `< leaseMs`. Non-leaders
	 * attempt a fresh acquire at least this often.
	 * @default leaseMs / 3
	 */
	renewMs?: number;
	/**
	 * Called on every Redis failure (renewal, fresh acquire, release).
	 * Use for structured logging. Errors never escape the renewal
	 * interval regardless - `onError` is observability, not control flow.
	 */
	onError?: (err: Error) => void;
	/**
	 * Map the lease key to a bounded label value for cardinality control
	 * on the four `leader_*` counters. Default: the identifier-free class `all`.
	 */
	mapKey?: (key: string) => string;
	/**
	 * New claims and `currentLeader` run while open, reporting results only when admitted.
	 * Lease renewal, bounded reclaim after a failed or late renewal, and release bypass the breaker without a verdict.
	 */
	breaker?: B;
	metrics?: MetricsRegistry;
}

export interface Leader {
	/**
	 * Synchronous cached check. Microsecond-cost. Call at the top of
	 * every cron tick / scheduled job.
	 */
	isLeader(): boolean;
	/**
	 * Single-GET diagnostic read of the current owner's instanceId.
	 * Returns `null` if unowned or on Redis failure (also calls `onError`
	 * in the failure case).
	 */
	currentLeader(): Promise<string | null>;
	/**
	 * Stop the renewal interval and best-effort release the lease so a
	 * sibling can take over within `renewMs`. The client's `quit()`
	 * calls it as well. Idempotent. Never throws - a release failure
	 * just means the lease will expire on its own.
	 */
	stop(): Promise<void>;
	/** This worker's identity (provided or generated). */
	readonly instanceId: string;
	/** The fully-prefixed lease key (useful for diagnostics). */
	readonly key: string;
}

/**
 * Create a cluster-wide leader-election primitive.
 */
export function createLeader(client: RedisClient | RedisClusterClient, options?: LeaderOptions<BreakerObserver>): Leader;
