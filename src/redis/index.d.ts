import type { Cluster, ClusterOptions, Redis, RedisOptions } from 'ioredis';

export interface RedisClientOptions {
	/** Redis connection URL. @default 'redis://localhost:6379' */
	url?: string;
	/** Prefix for the keys of all extensions and for `redis.key(k)`. @default '' */
	keyPrefix?: string;
	/** Listen for `sveltekit:shutdown` and disconnect. @default true */
	autoShutdown?: boolean;
	/** Override ioredis defaults: one retry, 5s command/connect/socket deadlines, no automatic replay of unanswered commands, reconnect without replay on READONLY errors, bounded startup buffering and no offline buffering after first ready. */
	options?: RedisOptions;
}

export interface RedisClient {
	/**
	 * The underlying ioredis instance. The error of a refused or aborted
	 * command carries the command's name in `error.command` and never its
	 * arguments, which ioredis attaches otherwise: keys, payloads, session
	 * tokens and, for a refused AUTH, the password. `duplicate()` connections
	 * behave the same way.
	 */
	readonly redis: Redis;
	/** The key prefix. */
	readonly keyPrefix: string;
	/** Prefix a key: `keyPrefix + key`. */
	key(key: string): string;
	/** Create a subscriber connection with bounded offline buffering and the same finite deadlines. Pass overrides to change options (e.g. `{ enableReadyCheck: false }` for subscriber clients). */
	duplicate(overrides?: RedisOptions): Redis;
	/** Stop the pub/sub buses of this client, release the leases of its leaders, finish the session writes of closed connections, gracefully disconnect all connections and remove the `sveltekit:shutdown` listener. Takes five seconds at most. */
	quit(): Promise<void>;
}

/**
 * Create a Redis client with lifecycle management.
 */
export function createRedisClient(options?: RedisClientOptions): RedisClient;

export interface RedisClusterClientOptions {
	/** Prefix for keys built by key() and for the keys of the extensions. @default '' */
	keyPrefix?: string;
	/** Listen for `sveltekit:shutdown` and disconnect. @default true */
	autoShutdown?: boolean;
}

/** Client for Redis Cluster or Valkey Cluster. Every Redis extension accepts it. */
export interface RedisClusterClient {
	/** The Cluster passed to createRedisClusterClient. */
	readonly redis: Cluster;
	readonly keyPrefix: string;
	/** Prefix a key. */
	key(key: string): string;
	/** Open another Cluster with the same nodes and options. `redisOptions` are merged. */
	duplicate(overrides?: ClusterOptions): Cluster;
	/** Stop the pub/sub buses of this client, release the leases of its leaders, finish the session writes of closed connections, then close the Cluster and its duplicates. Takes five seconds at most. */
	quit(): Promise<void>;
}

/** Wrap an ioredis Cluster with lifecycle management. quit() closes it. A Cluster with an ioredis keyPrefix is refused. */
export function createRedisClusterClient(cluster: Cluster, options?: RedisClusterClientOptions): RedisClusterClient;
