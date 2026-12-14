import type { PostgresStoreReadiness, PostgresStoreStatus } from './index.js';
import type { PgClient } from './index.js';
import type { MetricsRegistry } from '../prometheus/index.js';
import type { CircuitBreaker } from '../shared/breaker.js';

/** Resolver metadata persisted with an alarm (opaque to the store). */
export interface AlarmMeta {
	/** Stable resolver identity. When present, recovery never falls back to `path`. */
	alarmId?: string;
	path?: string;
	tenantId?: string | null;
}

/** One overdue alarm returned by `due(now)` for the realtime recovery poll. */
export interface AlarmRow {
	topic: string;
	at: number;
	meta: AlarmMeta | null;
	/** Exact positive decimal string; never convert it to a JavaScript number. */
	generation: string;
}

/** Exact retained execution identity, also the exclusive `executions()` cursor. */
export interface AlarmExecutionRef {
	topic: string;
	generation: string;
}

/** Exclusive keyset cursor for paging `due(nowMs, options)`. */
export interface AlarmDueCursor {
	fireAt: number;
	topic: string;
}

/** Optional pagination parameters for `due(nowMs, options)`. */
export interface PgAlarmDueOptions {
	/** Exclusive cursor `(fireAt, topic)` to resume after on the next page. */
	after?: AlarmDueCursor | null;
	/** Max alarms returned by this page. Defaults to the store's `dueBatch`. */
	limit?: number;
}

/** A claimed alarm, retained until completion or explicit disposition. */
export interface AlarmExecution extends AlarmRow {
	/** Starts at 1; each explicit requeue's next claim increments it. */
	attempt: number;
	status: 'claimed' | 'failed';
	claimedAt: number;
	/** Null until `fail` records the outcome. */
	failedAt: number | null;
	/** Stable failure classification; never the handler's raw error or payload. */
	errorClass: 'handler' | null;
}

export interface PgAlarmStoreOptions {
	/** Table name. Must match `[a-zA-Z_][a-zA-Z0-9_]*`. @default 'svti_alarms' */
	table?: string;
	/** Max alarms returned per `due(now)` sweep. @default 100 */
	dueBatch?: number;
	/** Apply the versioned schema migrations automatically through a session-capable connection; false only validates the schema read-only on ready(). @default true */
	autoMigrate?: boolean;
	breaker?: CircuitBreaker;
	metrics?: MetricsRegistry;
}

/**
 * A Postgres-backed durable alarm store implementing the realtime `AlarmStore` seam
 * (`configureAlarm({ store })`). Pure data-access - no background loop; the
 * leader-gated recovery poll lives in the realtime layer.
 */
export interface PgAlarmStore extends PostgresStoreReadiness {
	/** Migrate and validate, or validate read-only when autoMigrate is false. */
	ready(): Promise<void>;
	recheck(): Promise<PostgresStoreStatus>;
	/** Reserve a durable generation without changing the scheduled row; rejects at signed-64-bit exhaustion. */
	nextGeneration(topic: string): Promise<string>;
	/** Return the current row with its generation, or null. */
	get(topic: string): Promise<AlarmRow | null>;
	/** Commit only the latest reservation newer than the retained watermark; false for stale writes. */
	set(topic: string, at: number, meta: AlarmMeta | null | undefined, generation: string): Promise<boolean>;
	/**
	 * Cancel only the matching current generation; returns whether THIS call
	 * removed it. Retained executions are not affected.
	 */
	delete(topic: string, generation: string): Promise<boolean>;
	/**
	 * Atomically move the matching scheduled generation into retained execution
	 * storage and return its attempt, or null when it is absent, replaced or
	 * already claimed. At execution capacity it rejects with code
	 * `ALARM_CAPACITY` and leaves the schedule intact; retained work is never
	 * evicted.
	 */
	claim(topic: string, generation: string): Promise<{ attempt: number } | null>;
	/** Remove only this exact retained attempt (success, a misfire skip, or operator disposal). */
	complete(topic: string, generation: string, attempt: number): Promise<boolean>;
	/** Mark this exact attempt failed, keeping its metadata and deadline; false for an obsolete attempt. */
	fail(topic: string, generation: string, attempt: number, failure: { errorClass: 'handler'; failedAt: number }): Promise<boolean>;
	/** Read one retained execution, or null. Scheduled rows stay available through `get`. */
	getExecution(topic: string, generation: string): Promise<AlarmExecution | null>;
	/**
	 * Page retained executions ordered by topic then generation (byte order),
	 * after the exclusive cursor. Default limit 100, capped at 1000. Restrict to
	 * trusted operators: topics and metadata carry tenant scope.
	 */
	executions(options?: { limit?: number; after?: AlarmExecutionRef | null }): Promise<{ items: AlarmExecution[]; next: AlarmExecutionRef | null }>;
	/**
	 * Explicit retry: move a failed attempt back to the schedule at `at`, keeping
	 * its generation; the next claim gets `attempt + 1`. Returns false without
	 * changes when the attempt does not match, a schedule exists or a newer
	 * generation was reserved. A `claimed` record needs `allowAbandoned: true`,
	 * after confirming its worker stopped. Writes the schedule only; the
	 * realtime recovery poll dispatches it.
	 */
	requeue(topic: string, generation: string, attempt: number, options: { at: number; allowAbandoned?: boolean }): Promise<boolean>;
	/**
	 * Return the alarms whose `at <= nowMs`, ordered deterministically by
	 * `(fire_at ASC, topic ASC)`. Without `options`, returns the first `dueBatch`
	 * rows; pass `{ after: { fireAt, topic }, limit }` to paginate past unresolved
	 * head rows.
	 */
	due(nowMs: number, options?: PgAlarmDueOptions): Promise<AlarmRow[]>;
	/** Remove every pending alarm and invalidate reservations, retaining generation authority and retained executions. */
	clear(): Promise<void>;
	/** No-op (no background loop); present for parity with the other factories. */
	destroy(): Promise<void>;
}

/**
 * Create a Postgres-backed durable alarm store. Wire it into the realtime layer with
 * `configureAlarm({ store: createAlarmStore(client), leader: () => leader.isLeader() })`
 * so `live.alarm` survives a restart and fires once cluster-wide.
 */
export function createAlarmStore(
	client: PgClient,
	options?: PgAlarmStoreOptions
): PgAlarmStore;
