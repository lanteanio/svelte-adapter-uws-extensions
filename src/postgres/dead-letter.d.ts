import type { PostgresStoreReadiness, PostgresStoreStatus } from './index.js';
import type { PgClient } from './index.js';
import type { MetricsRegistry } from '../prometheus/index.js';
import type { CircuitBreaker } from '../shared/breaker.js';
import type { TraceContext } from '../shared/trace-context.js';

export interface PgDeadLetterOptions {
	/** Table name. @default 'svti_dead_letter' */
	table?: string;
	/**
	 * Retention target. Above it the oldest ids of the tenant scope holding the
	 * most records are evicted in bounded passes. @default 1000
	 */
	max?: number;
	/**
	 * Drop records older than this many ms (0 = no TTL). Reads exclude expired
	 * rows using the database clock. Bounded cleanup deletes them after writes
	 * and while idle. @default 0
	 */
	ttlMs?: number;
	/** Apply the versioned schema migrations automatically through a session-capable connection; false only validates the schema read-only on ready(). @default true */
	autoMigrate?: boolean;
	/**
	 * Maximum jitter delay between bounded cleanup passes (ms). 0 disables
	 * the timer; write-time cleanup remains. @default 60000
	 */
	cleanupInterval?: number;
	/** Circuit breaker for fault isolation. */
	breaker?: CircuitBreaker;
	/** Prometheus registry for the `dead_letter_added_total` and `dead_letter_evicted_total` counters. */
	metrics?: MetricsRegistry;
	/**
	 * Right-to-erasure: extract a record's owning userId at write time into a
	 * `user_id` column so `live.forget` can `DELETE WHERE user_id`. A finite number or bigint counts as its
	 * text; `null`, `undefined` and `''` mean no user. Without it, records
	 * are not user-purgeable.
	 */
	forgetUserId?: (record: DeadLetterRecord) => string | number | bigint | null | undefined;
	/** Shared webhooks require both extractors and give them only topic, event and
	 * data. Return the participant's trusted tenant id, or null for an untenanted user. */
	forgetTenantId?: (record: Pick<DeadLetterRecord, 'topic' | 'event' | 'data'>) => string | null;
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
 * Postgres dead-letter store. Matches svelte-realtime's in-memory
 * `DeadLetterStore` but every method is async. Wire it with
 * `configureWebhooks({ deadLetter: createDeadLetter(client) })`.
 */
export interface PgDeadLetterStore extends PostgresStoreReadiness {
	recheck(): Promise<PostgresStoreStatus>;
	/** `add` honors `key`: a repeat of a retained key returns its receipt. */
	readonly keyedAdd: true;
	/** True when both participant extractors are configured. */
	readonly sharedParticipantKeys: boolean;
	/**
	 * Returns the committed row ID even if retention cleanup fails or outlasts
	 * the five-second deadline, the
	 * ID of the retained row already holding `key` for this webhook and tenant
	 * (the repeat's content is not compared), or null when `purgeUser` erased
	 * the record's user after its delivery started (within the 10-minute
	 * fence), or when `ttlMs > 0` and a new capture's `failedAt` is already at
	 * or past that window. An existing live keyed receipt is still returned.
	 * `key` is 1 to 256 characters; another value throws a `TypeError`
	 * at once. `startedAt` is the monotonic delivery start and is never stored.
	 * A rejected insert can have an ambiguous transport outcome: repeat a keyed
	 * add to learn it. Settles within five seconds, with a `TimeoutError` if the
	 * database has not answered by then.
	 */
	add(rec: Omit<DeadLetterRecord, 'id' | 'key' | 'traceContext'> & { key?: string | null; startedAt?: number; traceContext?: TraceContext | null }): Promise<string | null>;
	get(id: string): Promise<DeadLetterRecord | null>;
	remove(id: string): Promise<boolean>;
	count(filter?: { topic?: string }): Promise<number>;
	list(filter?: { topic?: string; limit?: number }): Promise<DeadLetterRecord[]>;
	/** A bounded keyset page. A continuation remains usable after removal of its boundary row. */
	page(options?: { topic?: string; limit?: number; maxBytes?: number; after?: string | null }): Promise<{ records: DeadLetterRecord[]; next: string | null }>;
	/** Topic counts are own properties of a null-prototype record, including prototype-named topics. */
	summary(): Promise<{ total: number; byTopic: Record<string, number>; oldest: number | null; newest: number | null }>;
	/**
	 * Right-to-erasure: delete every record stamped with a user's id in the
	 * tenant scope (needs `forgetUserId`), and fence captures of deliveries
	 * already in flight. Throws `TypeError` unless `tenantId` is `null` or 1-64
	 * characters of `[a-zA-Z0-9_.:-]`.
	 */
	purgeUser(tenantId: string | null, userId: string): Promise<number>;
	clear(): Promise<void>;
	/** Stop retention maintenance and background metrics sampling. */
	destroy(): void;
}

/**
 * Create a Postgres-backed dead-letter store for svelte-realtime's
 * outbound-webhook DLQ - undeliverable events survive restarts and are shared
 * across the cluster.
 */
export function createDeadLetter(client: PgClient, options?: PgDeadLetterOptions): PgDeadLetterStore;
