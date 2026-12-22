import type { RedisClient, RedisClusterClient } from './index.js';
import type { MetricsRegistry } from '../prometheus/index.js';
import type { CircuitBreaker } from '../shared/breaker.js';
import type { TraceContext } from '../shared/trace-context.js';

export interface RedisDeadLetterOptions {
	/**
	 * Max retained records. Above it the oldest record of the tenant scope
	 * holding the most records is evicted first. @default 1000
	 */
	max?: number;
	/**
	 * Drop records older than this many ms on write (0 = no TTL). Reads
	 * exclude expired records immediately. @default 0
	 */
	ttlMs?: number;
	/** Circuit breaker for fault isolation. */
	breaker?: CircuitBreaker;
	/** Prometheus registry for the `dead_letter_added_total` and `dead_letter_evicted_total` counters. */
	metrics?: MetricsRegistry;
	/**
	 * Right-to-erasure: map a record to its owning userId so `live.forget` can
	 * drop the user's undelivered payloads (scanned at purge time over the bounded
	 * collection). A finite number or bigint counts as its text; `null`,
	 * `undefined` and `''` mean no user. Without it, records are not user-purgeable.
	 */
	forgetUserId?: (record: DeadLetterRecord) => string | number | bigint | null | undefined;
	/** Shared webhooks require both extractors and give them only topic, event and
	 * data. Return the participant's trusted tenant id, or null for an untenanted user. */
	forgetTenantId?: (record: Pick<DeadLetterRecord, 'topic' | 'event' | 'data'>) => string | null;
	/**
	 * How long a forget tombstone for one user in one tenant scope lives (its PX). A delivery whose total
	 * retry duration outlives this resurrects the erased payload once the tombstone
	 * expires; size it above your max retry budget. @default 600000 (10 minutes)
	 */
	forgetTombstoneMs?: number;
}

/** A retained, undeliverable outbound-webhook event. */
export interface DeadLetterRecord {
	id: string;
	webhookId: string;
	topic: string;
	event: string;
	data: unknown;
	attempts: number;
	error: string;
	failedAt: number;
	/** Validated W3C trace context captured for replay, or null when absent. */
	traceContext: TraceContext | null;
	/** The capture key the record was added under, or null for an unkeyed add. */
	key: string | null;
}

/**
 * The dead-letter store interface. Matches svelte-realtime's in-memory
 * `DeadLetterStore` but every method is async (Redis I/O). Wire it with
 * `configureWebhooks({ deadLetter: createDeadLetter(client) })`.
 */
export interface RedisDeadLetterStore {
	/** `add` honors `key`: a repeat of a retained key returns its receipt. */
	readonly keyedAdd: true;
	/** True when both participant extractors are configured. */
	readonly sharedParticipantKeys: boolean;
	/**
	 * Retain an undeliverable event; resolves the new record id, the id of the
	 * retained record already holding `key` for this webhook and tenant (the
	 * repeat's content is not compared), or `null` when dropped by a forget
	 * tombstone (the delivery was in flight when `live.forget` ran) or when
	 * `ttlMs > 0` and `failedAt` is already older than `ttlMs`. `key` is 1
	 * to 256 characters; another value throws a `TypeError` at once.
	 * `startedAt` is the delivery start as a monotonic stamp (threaded by
	 * svelte-realtime's `_fireWebhookOut`), used only for the forget-race check,
	 * never stored. Settles within five seconds, with a `TimeoutError` if Redis
	 * has not answered by then.
	 */
	add(rec: Omit<DeadLetterRecord, 'id' | 'key' | 'traceContext'> & { key?: string | null; startedAt?: number; traceContext?: TraceContext | null }): Promise<string | null>;
	/** Build missing indexes for an existing Redis collection before serving page and topic count. */
	ready(): Promise<void>;
	/** Descending failure time and numeric ID. Follow next until it is null, including after an empty page. */
	page(options?: { topic?: string; limit?: number; maxBytes?: number; after?: string | null }): Promise<{ records: DeadLetterRecord[]; next: string | null }>;
	get(id: string): Promise<DeadLetterRecord | null>;
	remove(id: string): Promise<boolean>;
	count(filter?: { topic?: string }): Promise<number>;
	list(filter?: { topic?: string; limit?: number }): Promise<DeadLetterRecord[]>;
	/** Topic counts are own properties of a null-prototype record, including prototype-named topics. */
	summary(): Promise<{ total: number; byTopic: Record<string, number>; oldest: number | null; newest: number | null }>;
	/**
	 * Right-to-erasure: drop every record belonging to a user (needs `forgetUserId`).
	 * An unreadable record, a throwing extractor or a failed Redis operation
	 * rejects with `code: 'ERASURE_INCOMPLETE'`, `erasureIncomplete: true` and
	 * the number of confirmed removals in `removed`. Repair the cause and retry.
	 * A record without a string `topic` counts as unreadable. The error message
	 * names the numeric queue ID of the first unreadable record.
	 * Throws `TypeError` unless `tenantId` is `null` or 1-64 characters of `[a-zA-Z0-9_.:-]`.
	 */
	purgeUser(tenantId: string | null, userId: string): Promise<number>;
	clear(): Promise<void>;
	/** Release the shared depth/age sampler owned by this store. */
	destroy(): void;
}

/**
 * Create a Redis-backed dead-letter store for svelte-realtime's outbound-webhook
 * DLQ - undeliverable events survive restarts and are shared across the cluster.
 */
export function createDeadLetter(client: RedisClient | RedisClusterClient, options?: RedisDeadLetterOptions): RedisDeadLetterStore;
