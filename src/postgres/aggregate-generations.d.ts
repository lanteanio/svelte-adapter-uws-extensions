import type { PgClient, PostgresStoreReadiness, PostgresStoreStatus } from './index.js';

export interface PgAggregateGenerationStoreOptions {
	/** Same 1-128 ASCII letters, digits, underscores or hyphens on every worker. */
	namespace: string;
	/** Maximum retained topics per namespace. Defaults to 100000. */
	maxTopics?: number;
	/** Namespace counter table. Its companion uses the same name followed by _marks. */
	table?: string;
	/** Migrate on first operation or ready(). Defaults to true. */
	autoMigrate?: boolean;
}

export interface AggregateErasureToken {
	readonly namespace: string;
	/** Canonical unsigned 128-bit decimal sequence, with zero reserved for the initial generation. */
	readonly sequence: string;
}

export interface PgAggregateGenerationStore extends PostgresStoreReadiness {
	recheck(): Promise<PostgresStoreStatus>;
	readonly namespace: string;
	/** Commit one new erasure identity. Refuses when the counter reaches 2^128-1. */
	issueErasure(): Promise<AggregateErasureToken>;
	/** Read a topic's committed mark on the primary, or zero when absent. */
	readGeneration(topic: string): Promise<AggregateErasureToken>;
	/** Commit the greater of the existing mark and a validated, issued token. */
	advanceGeneration(topic: string, erasure: AggregateErasureToken): Promise<AggregateErasureToken>;
}

/** A durable reset generation store for realtime({ aggregateGenerationStore }). */
export function createAggregateGenerationStore(client: PgClient, options: PgAggregateGenerationStoreOptions): PgAggregateGenerationStore;
