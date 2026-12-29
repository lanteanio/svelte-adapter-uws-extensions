/** A worker reports only counts and status. Keep identifying data in the open intent. */
export interface ForgetClusterReceipt {
	status: 'completed' | 'failed';
	rowsAffected: number;
	surfaces: Record<string, number>;
}

/** Outcomes keyed by the stable worker names in the roster. */
export type ForgetClusterWorkers = Record<string,
	| { status: 'pending' }
	| (ForgetClusterReceipt & { incarnation: string })
>;

/** Safe to inspect from trusted server code without retrieving the erasure payload. */
export interface ForgetClusterStatus {
	id: string;
	origin: string;
	workers: ForgetClusterWorkers;
}

/** Sensitive input retained durably while any worker still owes erasure. */
export interface ForgetClusterIntent {
	id: string;
	origin: string;
	shared: string[];
	run: {
		userId: string;
		tenantId: string | null;
		cascade: boolean | { crdt?: string[]; sharedCrdt?: string[] };
		aggregateErasure?: { readonly namespace: string; readonly sequence: string };
		/** When the erasure was requested, in epoch milliseconds. */
		at?: number;
	};
}

/** Two epoch times in milliseconds. `at` names the erasure of a document. Pages that synced before `until` may hold its old content. */
export interface ForgetClusterDocErasure {
	at: number;
	until: number;
}

/**
 * Durable inbox shared by every worker in a fixed roster. Check the current
 * incarnation atomically with each worker operation. Reject storage failures
 * and stale owners. Keep pending work through restarts and lost replies.
 */
export interface ForgetClusterStore {
	readonly workers: readonly string[];
	/** Current owner UUID, or null for a vacant worker slot. */
	owner(worker: string): Promise<string | null>;
	/** Claim a vacant slot or explicitly replace its known previous incarnation. */
	join(worker: string, incarnation: string, replace?: string | null): Promise<boolean>;
	/** Release only a matching incarnation. */
	leave(worker: string, incarnation: string): Promise<boolean>;
	/** Atomically persist a unique intent and enqueue it for every worker. */
	begin(worker: string, incarnation: string, intent: ForgetClusterIntent): Promise<boolean>;
	/** Atomically join a matching open intent or enqueue this one. Return the admitted job UUID. */
	beginOrJoin?(worker: string, incarnation: string, intent: ForgetClusterIntent): Promise<string>;
	/** Retire an open job without confirming it. Requires every worker slot to be vacant. */
	abandon?(id: string): Promise<boolean>;
	/** Return outstanding work in admission order without consuming it. */
	pending(worker: string, incarnation: string, limit: number): Promise<ForgetClusterIntent[]>;
	/** A completed receipt is final. Failed work remains pending for retry. */
	record(worker: string, incarnation: string, id: string, receipt: ForgetClusterReceipt): Promise<boolean>;
	/** Return null for an unknown request or an expired receipt. */
	get(id: string): Promise<ForgetClusterStatus | null>;
	/**
	 * Keep an erasure for each document digest, durably and without expiry. Of
	 * the stored and the new times keep the later ones, atomically for each
	 * document. Resolves `true` when all are stored. After a rejection some of
	 * them can be stored: repeat the call, which is safe any number of times.
	 */
	markErased?(digests: string[], erasure: ForgetClusterDocErasure): Promise<boolean>;
	/** The erasure of a document, or null. */
	erasure?(digest: string): Promise<ForgetClusterDocErasure | null>;
}

/** Options shared by stores implementing Realtime's worker inbox. */
export interface ForgetClusterStoreOptions {
	/** Stable namespace of 1 to 64 ASCII letters, digits, underscores or hyphens. */
	namespace: string;
	/** Immutable roster of up to 128 distinct stable worker names. */
	workers: readonly string[];
	/** Maximum open intents. Defaults to 1000. */
	maxPending?: number;
	/** Completed receipt retention in seconds. Defaults to 86400. */
	receiptTtlSeconds?: number;
}
