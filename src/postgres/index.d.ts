import type { Pool, PoolClient, PoolConfig, QueryResult, QueryConfig, Client } from 'pg';
import type { MetricsRegistry } from '../prometheus/index.js';

export type PgClientOptions = ({ connectionString: string | undefined } | { pool: Pool }) & {
	/** Accepts an environment variable. Construction fails if it is missing and no pool is supplied. */
	connectionString?: string | undefined;
	/**
	 * An existing `pg.Pool` to wrap instead of constructing a new one. Use
	 * when your app already maintains a pool (raw `pg` use elsewhere,
	 * another framework integration) and you want a single connection
	 * footprint against the database. When provided, `autoShutdown`
	 * defaults to `false` (the caller owns the pool's lifecycle) and
	 * `end()` never closes it.
	 *
	 * `connectionString` and `pool` are mutually exclusive in spirit, but
	 * you may pass `connectionString` alongside `pool` to enable
	 * `createClient()` (a dedicated `pg.Client` for LISTEN/NOTIFY) without
	 * losing the shared-pool ownership story.
	 */
	pool?: Pool;
	/** Call `end()` on `sveltekit:shutdown`; only an owned pool is closed. @default `true` when the client owns the pool, `false` when `pool` is provided. */
	autoShutdown?: boolean;
	/** Owned pools default to connectionTimeoutMillis: 10000, query_timeout: 30000,
	 * statement_timeout: 30000. Override each with 0 to disable it. Does not reconfigure an external pool; still configures createClient() when connectionString is supplied. */
	options?: PoolConfig;
	/** Maximum unsettled wrapper queries and checkouts, including queued replay writes. Set to 0 to disable. @default 100 for owned pools, 0 for external pools */
	maxInFlight?: number;
	/** Optional bounded-label admission, duration, timeout and driver waiter metrics. */
	metrics?: MetricsRegistry;
	/**
	 * Send named prepared statements to PostgreSQL. Set to `false` when routing
	 * through a transaction-pooling proxy that does not support protocol-level
	 * prepared statements (such as PgBouncer < 1.23, PgBouncer with
	 * `max_prepared_statements = 0`, or AWS RDS Proxy) to omit `name` from
	 * query config objects on `query()`, `connect()`, and `createClient()`.
	 * @default true
	 */
	preparedStatements?: boolean;
};

export interface PgOperationOptions {
	/** Stops the caller's wait, not the database operation. Capacity remains reserved
	 * until the underlying operation settles. An abandoned checkout is released when acquired.
	 * Use AbortSignal.timeout(ms) for a caller deadline. SQL may still execute after abort. */
	signal?: AbortSignal;
}

export interface PgClient {
	/** Bounded read-only connectivity and PostgreSQL 16+ check. */
	check(options?: { timeoutMs?: number }): Promise<{ serverVersionNum: number }>;
	/** The underlying pg Pool. */
	readonly pool: Pool;
	/** Whether named prepared statements are sent to PostgreSQL. */
	readonly preparedStatements: boolean;
	/** Run a query. */
	query(text: string | QueryConfig, values?: any[], options?: PgOperationOptions): Promise<QueryResult>;
	/**
	 * Acquire a dedicated connection from the pool. Prefer this over
	 * `pool.connect()`: connection acquisition is the failure mode whose pg
	 * error text carries the DSN, and a raw handle bypasses redaction
	 * entirely. The returned client's `query` redacts too; `release` is
	 * unchanged.
	 */
	connect(options?: PgOperationOptions): Promise<PoolClient>;
	/**
	 * Create a standalone pg.Client with the same connection config (not
	 * from the pool). Defaults to `keepAlive: true` and `keepAliveInitialDelayMillis: 30000`
	 * unless overridden in `options`. Owned factories track it until end(); external-pool wrappers leave it caller-owned. Throws if no connectionString was provided or owned shutdown has begun.
	 */
	createClient(): Client;
	/**
	 * Stop registered notification bridges and task runners, drain pending replay writes
	 * on an owned client, close owned standalone sessions,
	 * then close the pool, and remove the `sveltekit:shutdown` listener. Leaves an
	 * externally-provided pool, its sessions and its runners open (the caller owns that lifecycle).
	 * Waits up to five seconds for destroyed task runners to return unstarted claims.
	 * On an external pool the same grace period covers pending replay writes.
	 */
	end(): Promise<void>;
}

/**
 * Create a Postgres client with lifecycle management.
 */
export function createPgClient(options: PgClientOptions): PgClient;

export type PostgresStore = 'replay' | 'idempotency' | 'jobs' | 'tasks' | 'dead-letter' | 'alarm-store' | 'forget-jobs' | 'forget-cluster' | 'aggregate-generations';
export interface PostgresSchemaOptions {
	store: PostgresStore;
	/** Defaults to the corresponding store factory's table name. */
	table?: string;
}
export interface PostgresMigration {
	version: number;
	checksum: string;
	statements: string[];
}
export interface PostgresMigrationOptions extends PostgresSchemaOptions {
	/** Database lock wait limit in milliseconds. Positive and finite. @default 5000 */
	lockTimeoutMs?: number;
	/** Database execution limit per statement in milliseconds. Positive and finite. @default 30000 */
	statementTimeoutMs?: number;
}
export interface PostgresSweepFailure {
	name: 'PostgresSweepError';
	/** Five-character SQLSTATE when the driver supplied one. */
	code: string | null;
}
export interface PostgresStoreStatus {
	state: 'idle' | 'checking' | 'ready' | 'failed';
	/** Latest initialization or schema-comparison error. Initialization errors can be raw driver errors; map to safe fields rather than serializing verbatim to an HTTP response. */
	error: Error | null;
}
export interface PostgresStoreReadiness {
	/** Migrate automatically, or inspect the schema read-only when autoMigrate is false. Failed calls can be retried. */
	ready(): Promise<void>;
	/** Last initialization or completed catalog comparison, read without a database query. */
	status(): PostgresStoreStatus;
	/** Read-only catalog comparison. Schema differences resolve as failed. An incomplete check rejects and preserves the last observation. */
	recheck?(): Promise<PostgresStoreStatus>;
}
/** Ordered, checksummed SQL for the selected store. Does not access the database. */
export function postgresMigrations(options: PostgresSchemaOptions): PostgresMigration[];
/** Apply resumable migrations with a schema-owner client and a dedicated session. */
export function migrate(client: PgClient, options: PostgresMigrationOptions): Promise<void>;
/** Read-only catalog, required privileges and present migration-ledger validation. */
export function validateSchema(client: PgClient, options: PostgresSchemaOptions): Promise<void>;
/** Check connectivity, component readiness and any reported failed status. Pass recheck to compare live catalogs where supported. Store failures produce an AggregateError. */
export function postgresReadiness(client: PgClient, components?: readonly (Pick<PostgresStoreReadiness, 'ready'> & Partial<Pick<PostgresStoreReadiness, 'status' | 'recheck'>>)[], options?: { recheck?: boolean }): Promise<void>;
