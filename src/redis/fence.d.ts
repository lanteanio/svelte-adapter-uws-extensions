import type { RedisClient, RedisClusterClient } from './index.js';

export interface RedisFenceOptions {
	/** Prefix prepended (after the client keyPrefix) to every fence key. @default 'fence:' */
	keyPrefix?: string;
}

/**
 * Fence provider contract consumed by the Postgres task runner via the
 * `fence` option. All three methods are called by the runner's state
 * machine; the runner pairs them with its own Postgres operations.
 */
export interface TaskFenceProvider {
	/**
	 * Set the fence in the external store with the given TTL. Called once per
	 * attempt right after the Postgres row is inserted, claimed, or rearmed.
	 *
	 * When `generation` is provided (a strictly monotonic positive integer),
	 * the provider rejects stale or conflicting writes by returning `false`.
	 * Custom providers that do not enforce generations may return `void`.
	 */
	acquire(taskId: string, fence: string, ttlSec: number, generation?: number): Promise<boolean | void>;
	/** Refresh the fence's TTL conditionally on value match. Returns true if still owned, false if lost. */
	heartbeat(taskId: string, fence: string, ttlSec: number): Promise<boolean>;
	/** Delete the fence (conditional on value match) when the attempt commits, fails terminally, or is aborted. */
	release(taskId: string, fence: string): Promise<void>;
}

/** A provider without generations, or a wrapper that forwards three arguments. */
export interface FenceProvider extends TaskFenceProvider {
	acquire(taskId: string, fence: string, ttlSec: number): Promise<void>;
}

export interface RedisFenceProvider extends FenceProvider {}

export interface GenerationFenceProvider extends RedisFenceProvider {
	/**
	 * Set the fence in Redis with the given TTL. When `generation` is provided,
	 * atomically fences the write against lower or conflicting generations and
	 * returns `false` if rejected. Without `generation`, performs an unfenced
	 * plain-string overwrite.
	 */
	acquire(taskId: string, fence: string, ttlSec: number, generation?: undefined): Promise<void>;
	acquire(taskId: string, fence: string, ttlSec: number, generation: number): Promise<boolean>;
	acquire(taskId: string, fence: string, ttlSec: number, generation?: number): Promise<boolean | void>;
}

/**
 * Create a Redis fence provider for the Postgres task runner. The
 * Postgres row remains the canonical record of task state; this
 * provider mirrors the fence value to a Redis key with a short TTL
 * refreshed by heartbeat. The runner consults both sources on every
 * heartbeat tick; either reporting "lost" aborts the handler.
 */
export function createRedisFence(client: RedisClient | RedisClusterClient, options?: RedisFenceOptions): GenerationFenceProvider;
