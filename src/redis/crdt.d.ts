import type { RedisClient, RedisClusterClient } from './index.js';
import type { CircuitBreaker } from '../shared/breaker.js';
import type { MetricsRegistry } from '../prometheus/index.js';

export interface CrdtClusterOptions {
	/**
	 * Per-topic persist-lease TTL (ms). A store can outlive this lease.
	 * Set it above the document's `debounceWait` so the
	 * holder keeps renewing across scheduled stores and the lease only rotates
	 * when the holder goes quiet or dies. Default 6000 (suits the 2s document
	 * debounce default). A newly acquired lease waits up to a third of it for
	 * a sync round with the peers before the write is allowed.
	 */
	persistLeaseMs?: number;
	/**
	 * Reject inbound relay messages larger than this BEFORE JSON.parse.
	 * Default 1048576. A larger envelope (a big update or full document
	 * state) is sent as parts that each fit, so every instance must use the
	 * same value.
	 */
	maxEnvelopeBytes?: number;
	/**
	 * Optional circuit breaker. While it is open no relay is published; every
	 * topic whose traffic it refused is resynced with the peers once it closes.
	 */
	breaker?: CircuitBreaker;
	/**
	 * Observe a failed relay handler, a failed subscription (the subscriber
	 * reopens and resyncs), or a relay envelope too large to send even in
	 * parts (code `RELAY_ENVELOPE_TOO_LARGE`, once per held document;
	 * `acquirePersist` then allows a write only while no other instance can
	 * hold edits it would erase, see there).
	 */
	onError?: (err: unknown) => void;
	/**
	 * Optional Prometheus metrics registry for sync-window and persist-lease counters
	 * (`crdt_sync_window_incomplete_total`, `crdt_persist_lease_renewals_total`,
	 * `crdt_persist_lease_lost_total`).
	 */
	metrics?: MetricsRegistry;
}

/** Inbound relay handlers the realtime layer registers via `onMessage`. */
export interface CrdtClusterHandlers {
	/** A peer applied an update: apply it to the local replica and fan it out. */
	onUpdate?: (declKey: string, topic: string, bytes: Uint8Array) => void;
	/**
	 * A peer cold-joined or is resyncing: if this instance holds the topic,
	 * reply with the updates it lacks. The coordinator also calls it to read
	 * the local replica's full state (an empty state vector, a local
	 * `fromInstance`), so the reply must be sent synchronously.
	 * A digest reply waits for a returned promise to fulfill. A rejection
	 * suppresses that reply and calls `onError`.
	 */
	onSyncRequest?: (declKey: string, topic: string, stateVector: Uint8Array, fromInstance: string) => void;
	/** A peer answered this instance's sync request: apply the catch-up diff and fan it out. */
	onSyncReply?: (declKey: string, topic: string, bytes: Uint8Array) => void;
	/**
	 * Lightweight check for whether this instance currently holds a loaded
	 * replica for `(declKey, topic)`. Used by background sweeps so the
	 * coordinator does not need to encode full document state via
	 * `onSyncRequest` solely to test liveness. When omitted, the coordinator
	 * falls back to probing `onSyncRequest`.
	 */
	hasTopic?: (declKey: string, topic: string) => boolean;
}

export interface CrdtPersistLease {
	/** Whether this instance may persist the topic. On denial retain unsaved edits and retry. */
	acquired: boolean;
	/**
	 * True when this instance newly acquired the lease and no earlier
	 * `acquirePersistDetailed` call reported it fresh; false for a later
	 * renewal or a denial. The flag clears when the call returns it, not when
	 * the caller's write succeeds.
	 */
	fresh: boolean;
}

/** Context supplied to a `withPersistLease` callback while the persist lease is held. */
export interface CrdtPersistLeaseContext {
	/** True when this acquisition started a fresh lease. Merge the stored snapshot before writing. */
	readonly fresh: boolean;
	/**
	 * A safe integer that grows with every lease of the topic, though not by
	 * one. Pass it to the storage and write only when it is larger than the
	 * stored one, so a writer that stalled past its lease changes nothing.
	 */
	readonly fence: number;
	/**
	 * Aborted with code `CRDT_PERSIST_LEASE_LOST` if periodic lease renewal
	 * observes lease loss, the local lease deadline expires, the coordinator is
	 * destroyed, or the work takes longer than 120 seconds (`persistLeaseMs` if
	 * that is longer). In the last case the call rejects with the same error.
	 */
	readonly signal: AbortSignal;
}

/** Outcome of `withPersistLease(topic, fn)`. */
export interface CrdtPersistLeaseResult<T> {
	/** True when this instance acquired the lease and invoked `fn`. */
	acquired: boolean;
	/** True when the acquired lease was fresh. */
	fresh: boolean;
	/** Fence of this lease, or null when not acquired. */
	fence: number | null;
	/** True if the lease was lost or coordinator destroyed before `fn` settled. */
	aborted: boolean;
	/** Return value of `fn`, or undefined when not acquired. */
	value: T | undefined;
}

/** Optional third argument forwarded to `persist.store(topic, state, options)`. */
export interface CrdtPersistStoreOptions {
	/** Grows with every lease of the topic. Write only when it is larger than the stored one. */
	readonly fence: number;
	/** Aborted when the lease is lost and after the time limit of the whole run. */
	readonly signal: AbortSignal;
}

/** Persistence adapter accepted by `persistWithLease`. Backwards-compatible with 2-arg `store(topic, state)`. */
export interface CrdtPersistAdapter<TState = Uint8Array> {
	load?: (topic: string, options?: { signal: AbortSignal }) => Promise<TState | null | undefined> | TState | null | undefined;
	store: (topic: string, state: TState, options?: CrdtPersistStoreOptions) => Promise<unknown> | unknown;
}

/** State-building hooks accepted by `persistWithLease`. */
export interface CrdtPersistHooks<TState = Uint8Array> {
	/** Return the current encoded state to persist (or null/undefined to skip storing). */
	getState: () => Promise<TState | null | undefined> | TState | null | undefined;
	/** Merge a non-null snapshot returned by `persist.load` before calling `getState`. */
	merge?: (loaded: TState) => Promise<void> | void;
	/** Call `persist.load` even if an existing un-scoped lease was upgraded (`fresh === false`). */
	alwaysLoad?: boolean;
}

/** Outcome of `persistWithLease`. */
export interface CrdtPersistRunResult {
	/** True when this instance acquired the persist lease. */
	acquired: boolean;
	/** True when `persist.store` was invoked and completed. */
	stored: boolean;
	/** True when the acquired lease was fresh. */
	fresh: boolean;
	/** Fence of this lease, or null when not acquired. */
	fence: number | null;
	/** True if lease loss or coordinator destruction aborted the lease. */
	aborted: boolean;
}

/**
 * The cluster coordinator for conflict-free documents. Pure transport: it
 * relays applied updates so every instance's replica converges, answers
 * cold-join sync requests, resyncs the replicas after the relay lost traffic,
 * and coordinates snapshot writers with a per-topic lease. The realtime layer
 * owns the adapter replica.
 */
export interface CrdtCluster {
	/** This instance's relay identity (stable for the coordinator's life). */
	readonly instanceId: string;
	/** Register the inbound handlers and start the relay subscriber (once). */
	onMessage(handlers: CrdtClusterHandlers): void;
	/** Relay one applied update to peers so their replicas converge. */
	relayUpdate(declKey: string, topic: string, bytes: Uint8Array | number[]): void;
	/** Broadcast a cold-join sync request carrying this replica's state vector. */
	requestSync(declKey: string, topic: string, stateVector: Uint8Array | number[]): void;
	/** Answer a peer's sync request with the updates it lacks (targeted at one instance). */
	sendSyncReply(declKey: string, topic: string, bytes: Uint8Array | number[], toInstance: string): void;
	/**
	 * Acquire or renew the topic's snapshot lease. Resolves
	 * true when this instance holds the per-topic persist lease and may write.
	 * On false, reject the replica's store hook to retain unsaved edits and
	 * retry. Return false from that hook only if the edits are already durable
	 * elsewhere. A newly acquired lease, and
	 * one renewed while a resync of the topic runs, first waits for a sync
	 * round with the peers (at most a third of `persistLeaseMs`). Rejects on a
	 * Redis error, and with code `CRDT_RELAY_PENDING` while local edits to the
	 * topic have not reached the peers (a relay that failed, or one Redis has
	 * not confirmed within that window) or while the replica has not synced
	 * with them after the relay lost traffic (a sync round the breaker refused,
	 * or whose request failed or was not confirmed within that window), so the
	 * caller's persistence schedule retries and keeps the replica loaded. A
	 * stored snapshot is replaced, not merged, so for a topic whose local
	 * state is too large to push even in parts the write is allowed only
	 * after a resync round in which every peer answered that it holds the
	 * same state or nothing; every other subscriber of the relay channel
	 * counts as a peer (on a Redis Cluster, `PUBSUB NUMSUB` summed over every
	 * node), and one that does not answer holds the write back, retryably.
	 * Once a peer holds a different state, or a sync request or reply
	 * for the topic cannot be sent, the sender and the requester it answered
	 * reject with the same code until they restart, its `cause` the
	 * `RELAY_ENVELOPE_TOO_LARGE` error, and keep the replica loaded.
	 */
	acquirePersist(topic: string): Promise<boolean>;
	/**
	 * The same lease and convergence barrier as `acquirePersist`, plus a
	 * `fresh` signal. A new lease stays pending as fresh through rejected
	 * barriers and boolean `acquirePersist` calls until this method first
	 * resolves with it acquired; that result reports `fresh: true` and clears
	 * the flag. On a fresh result the document layer must merge the persisted
	 * snapshot before its first replacement write. Because the flag clears when
	 * this call returns, not when the write succeeds, a caller that can still
	 * abort or fail its store after a fresh result (a cancelled write, an empty
	 * diff, a failed load or store) keeps its own merge-pending flag until a
	 * store succeeds. A topic the coordinator stops holding drops its pending
	 * flag.
	 */
	acquirePersistDetailed(topic: string): Promise<CrdtPersistLease>;
	/**
	 * Acquire a per-topic persist lease with a unique owner token and a
	 * growing fence, periodically renew it every `persistLeaseMs / 3`
	 * via owner-checked `PEXPIRE` while `fn` runs, abort `signal` if renewal
	 * observes lease loss, and release via owner-checked `DEL` in `finally`.
	 */
	withPersistLease<T>(
		topic: string,
		fn: (ctx: CrdtPersistLeaseContext) => Promise<T> | T
	): Promise<CrdtPersistLeaseResult<T>>;
	/**
	 * Run a full snapshot persistence cycle (`load` -> optional `merge` ->
	 * `getState` -> `store(topic, state, { fence, signal })`) under a renewed
	 * and fenced persist lease. Skips `store` when the lease was lost or ran
	 * out before it.
	 */
	persistWithLease<TState = Uint8Array>(
		topic: string,
		persist: CrdtPersistAdapter<TState>,
		hooks: (() => Promise<TState | null | undefined> | TState | null | undefined) | CrdtPersistHooks<TState>
	): Promise<CrdtPersistRunResult>;
	/** Tear down the relay subscriber. Idempotent. */
	destroy(): void;
}

/**
 * Create the cluster coordinator for `live.doc` / `live.map` / `live.array`.
 * Attach it as `platform.crdt = createCrdtCluster(client)` (the same wiring as
 * the other Redis plugins); `bus.wrap` forwards it and the realtime layer
 * detects `platform.crdt` to route relay / cold-join / persist-gating through
 * it. Without it, `live.doc` runs single-instance.
 */
export function createCrdtCluster(client: RedisClient | RedisClusterClient, options?: CrdtClusterOptions): CrdtCluster;
