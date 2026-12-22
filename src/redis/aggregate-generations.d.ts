import type { RedisClient, RedisClusterClient } from './index.js';

export interface AggregateGenerationStoreOptions {
	/** The store namespace: 1-128 ASCII letters, digits, underscores or hyphens. Every worker uses the same one. */
	namespace: string;
	/** Topics the namespace keeps a mark for. Advancing a new topic past it is refused; marks are never evicted. Default 100000. */
	maxTopics?: number;
	/** Send every operation with `WAIT minReplicas replicationTimeoutMs` behind it, on a connection of its own; throw when fewer replicas acknowledged the write. */
	durability?: 'replicated';
	/** Replicas that must acknowledge a write under `durability: 'replicated'`. Default 1. */
	minReplicas?: number;
	/** The WAIT timeout in milliseconds, at least 1. Default 1000. */
	replicationTimeoutMs?: number;
}

/** A store-issued aggregate erasure identity. Contains no user identity. */
export interface AggregateErasureToken {
	/** The store namespace. */
	readonly namespace: string;
	/** Canonical unsigned 128-bit decimal sequence; issued identities start at 1, "0" is the initial generation. */
	readonly sequence: string;
}

/**
 * The `AggregateGenerationStore` `svelte-realtime` takes as
 * `realtime({ aggregateGenerationStore })`. Operations reject with an `Error`
 * whose `code` is `'INVALID'`, `'NAMESPACE'`, `'UNISSUED'`, `'CAPACITY'`,
 * `'EXHAUSTED'`, `'CORRUPT'`, `'REDIS_REPLICATION_CAPACITY'` or `'REPLICATION'`,
 * or with the Redis error.
 */
export interface RedisAggregateGenerationStore {
	readonly namespace: string;
	/** Durably allocate the next erasure identity: the last sequence plus one, starting at 1, never reused. Refuses at 2^128-1. */
	issueErasure(): Promise<AggregateErasureToken>;
	/** Read a well-formed Unicode topic's high-water mark from the master, sequence "0" for a topic never reset. */
	readGeneration(topic: string): Promise<AggregateErasureToken>;
	/**
	 * Validate the issued token and atomically persist max(mark, token) for the
	 * well-formed Unicode topic. Returns the committed mark, also for a duplicate or older token.
	 */
	advanceGeneration(topic: string, erasure: AggregateErasureToken): Promise<AggregateErasureToken>;
}

/**
 * Create a Redis-backed aggregate generation store. Every worker passes the
 * same namespace; the application issues one token per logical erasure and
 * hands it to `live.forget(userId, { aggregateErasure })` on every worker.
 */
export function createAggregateGenerationStore(client: RedisClient | RedisClusterClient, options: AggregateGenerationStoreOptions): RedisAggregateGenerationStore & {
	/** Release owned replication sockets and reject outstanding replicated writes. Idempotent. */
	destroy(): void;
};
