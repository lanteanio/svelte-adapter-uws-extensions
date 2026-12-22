import type { CircuitBreaker } from '../shared/breaker.js';
import type { RedisClient, RedisClusterClient } from './index.js';

export type ForgetJobStatus = 'pending' | 'failed' | 'exhausted' | 'completed' | 'abandoned';
export interface RedisForgetJobStoreOptions {
	max?: number;
	/** Guard the idle retention pass. */
	breaker?: CircuitBreaker;
}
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
export interface RedisForgetJobStore {
	begin(intent: ForgetJobIntent): Promise<void>;
	renew(request: { id: string; runId: string; leaseMs: number }): Promise<boolean | 'cancelled'>;
	claim(request: { id: string; runId: string; leaseMs: number; exhausted?: boolean }): Promise<ForgetJobClaim | null>;
	complete(outcome: { id: string; runId: string; rowsAffected: number }): Promise<boolean | 'cancelled'>;
	fail(outcome: { id: string; runId: string; code: string; failedSurfaces: string[]; sharedDone: string[]; rowsAffected: number; retryAfterMs: number; exhausted: boolean }): Promise<boolean | 'cancelled'>;
	abandon(request: { id: string; runId?: string }): Promise<boolean | 'cancelled'>;
	get(request: { id: string }): Promise<ForgetJobRecord | null>;
	list(filter?: { status?: ForgetJobStatus; limit?: number }): Promise<ForgetJobRecord[]>;
	due(request: { limit: number; exhausted?: boolean }): Promise<ForgetJobRecord[]>;
	clear(): Promise<void>;
	/** Stop local metadata maintenance without deleting durable jobs. */
	destroy(): void;
}

/**
 * Server-clock leases and atomic cancellation for durable erasure jobs.
 * Completed and abandoned records contain no user payload and expire logically
 * after 30 days. Bounded physical cleanup runs on operations and each minute
 * while a store is active, and resumes when a process opens the store again.
 * Redis 6.2 or later; all script keys share one Cluster slot.
 */
export function createForgetJobStore(client: RedisClient | RedisClusterClient, options?: RedisForgetJobStoreOptions): RedisForgetJobStore;
