import type { ForgetClusterIntent, ForgetClusterStore, ForgetClusterStoreOptions } from '../shared/forget-cluster.js';
import type { PgClient, PostgresStoreReadiness, PostgresStoreStatus } from './index.js';

export type ForgetJobStatus = 'pending' | 'failed' | 'exhausted' | 'completed' | 'abandoned';
export interface ForgetJobIntent {
	id: string;
	runId: string;
	leaseMs: number;
	userIdHash: string;
	tenantId: string | null;
	userId: string;
	cascade: boolean | { crdt?: string[] };
	shared: string[];
}
export interface ForgetJobRecord {
	id: string;
	userIdHash: string | null;
	tenantId: string | null;
	status: ForgetJobStatus;
	attempts: number;
	createdAt: number;
	updatedAt: number;
	completedAt: number | null;
	retryAt: number | null;
	rowsAffected: number;
	error: { code: string; failedSurfaces: string[] } | null;
}
export interface ForgetJobClaim {
	userId: string;
	userIdHash: string;
	tenantId: string | null;
	cascade: boolean | { crdt?: string[] };
	attempts: number;
	shared: string[];
}
export interface PgForgetJobStoreOptions {
	/** Table name. @default 'svti_forget_jobs' */
	table?: string;
	/** Capacity; positive integers override the reference default of 10000. */
	max?: number;
	/** Apply migrations automatically; false validates readiness read-only. @default true */
	autoMigrate?: boolean;
}
export interface PgForgetJobStore extends PostgresStoreReadiness {
	recheck(): Promise<PostgresStoreStatus>;
	begin(intent: ForgetJobIntent): Promise<void>;
	renew(req: { id: string; runId: string; leaseMs: number }): Promise<boolean | 'cancelled'>;
	claim(req: { id: string; runId: string; leaseMs: number; exhausted?: boolean }): Promise<ForgetJobClaim | null>;
	complete(req: { id: string; runId: string; rowsAffected: number }): Promise<boolean | 'cancelled'>;
	fail(req: { id: string; runId: string; code: string; failedSurfaces: string[]; sharedDone: string[]; rowsAffected: number; retryAfterMs: number; exhausted: boolean }): Promise<boolean | 'cancelled'>;
	abandon(req: { id: string; runId?: string }): Promise<boolean | 'cancelled'>;
	get(req: { id: string }): Promise<ForgetJobRecord | null>;
	list(filter?: { status?: ForgetJobStatus; limit?: number }): Promise<ForgetJobRecord[]>;
	due(req: { limit: number; exhausted?: boolean }): Promise<ForgetJobRecord[]>;
	clear(): Promise<void>;
	/** Stop bounded idle retention maintenance. Completed/abandoned records expire after 30 days. */
	destroy(): void;
}
export function createForgetJobStore(client: PgClient, options?: PgForgetJobStoreOptions): PgForgetJobStore;

export interface PgForgetClusterStoreOptions extends ForgetClusterStoreOptions {
	/** Base table name. The tables of requests and erased documents append _requests and _documents. @default 'svti_forget_cluster' */
	table?: string;
	/** Apply migrations automatically. Set false to validate the existing schema. @default true */
	autoMigrate?: boolean;
}
export interface PgForgetClusterStore extends ForgetClusterStore, PostgresStoreReadiness {
	abandon(id: string): Promise<boolean>;
	beginOrJoin(worker: string, incarnation: string, intent: ForgetClusterIntent): Promise<string>;
	recheck(): Promise<PostgresStoreStatus>;
}
/** Persistent worker slots have no lease. Replace a known owner only after confirming its process has stopped. */
export function createForgetClusterStore(client: PgClient, options: PgForgetClusterStoreOptions): PgForgetClusterStore;
