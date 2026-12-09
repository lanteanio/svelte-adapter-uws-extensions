import type { RedisClient } from './index.js';
import type { CircuitBreaker } from '../shared/breaker.js';

export interface SmoothClusterOptions {
	/**
	 * Per-topic ownership-lease TTL (ms). The lease holder is the sole tick
	 * authority for a topic; the realtime layer renews it (`renewOwner`) at most
	 * every three seconds or a third of the granted duration while it holds live
	 * entities, so the lease only rotates when the holder goes quiet or dies.
	 * A grant guarantees the caller 98% of this; the rest absorbs clock rate
	 * differences between Redis and the instance. Default 10000.
	 */
	leaseMs?: number;
	/**
	 * Logical wire topics hosted here, such as ['__smooth:arena'] (including
	 * their cells). Enables room channels. Omit for passive delivery of all
	 * rooms and legacy-compatible room publishing during a rolling upgrade.
	 */
	roomTopics?: string[];
	/** Enable Redis 7+ shard subscriptions for roomTopics. Stage 'receive' on each room host before selecting 'publish'. */
	shardedRooms?: 'receive' | 'publish';
	/** Reject inbound relay envelopes larger than this BEFORE JSON.parse. Default 1048576. */
	maxEnvelopeBytes?: number;
	/**
	 * TTL (ms) for a topic's warm-handoff snapshot (written by the owner when
	 * `live.smooth({ snapshot: true })` is set). Each owner write refreshes it,
	 * so a live owner's snapshot never expires and a dead owner's self-expires
	 * this long after its last write. Default 3x leaseMs.
	 */
	snapshotTtlMs?: number;
	/** Optional circuit breaker; when open, outbound relays are skipped. */
	breaker?: CircuitBreaker;
	/** Observe a relay-subscriber failure (the subscriber tears down so a later relay re-subscribes). */
	onError?: (err: unknown) => void;
}

/**
 * A tenure's epoch: a positive canonical decimal string without leading zeros.
 * Compare by length, then by characters; never convert it to a number.
 */
export type SmoothOwnershipEpoch = string;

/** A granted ownership lease. */
export interface SmoothOwnershipLease {
	/** The tenure's epoch, greater than every earlier epoch of the topic. */
	epoch: SmoothOwnershipEpoch;
	/** The duration (ms) the lease is guaranteed for, measured from just before the call. */
	leaseMs: number;
}

/** Inbound relay handlers the realtime layer registers via `onMessage`. */
export interface SmoothClusterHandlers {
	/** Owner: enqueue a forwarded command batch (one envelope, intra-batch order preserved). */
	onCommand?: (wireTopic: string, identity: string, originInstance: string, batch: unknown[]) => void;
	/** Owner: ensure the entity and answer the cold-join sync via `sendSyncReply`. */
	onSync?: (wireTopic: string, identity: string, originInstance: string, corr: string) => void;
	/** Requester: resolve the pending sync awaiting this `corr` with the owner's catalog. */
	onSyncReply?: (wireTopic: string, corr: string, payload: unknown, epoch: SmoothOwnershipEpoch) => void;
	/** Every instance: re-emit the owner's broadcast to local subscribers (deduped by `epoch` and `seq`, author excluded). */
	onBroadcast?: (wireTopic: string, event: string, data: unknown, excludeIdentity: string | undefined, seq: number, ownerInstance: string, epoch: SmoothOwnershipEpoch) => void;
	/** The commanding client's instance: deliver the ack to its local socket. */
	onAck?: (wireTopic: string, identity: string, payload: unknown, epoch: SmoothOwnershipEpoch) => void;
	/** Owner: drop the departed client's surrogate and broadcast the entity removal. */
	onLeave?: (wireTopic: string, identity: string, originInstance: string) => void;
	/** Owner: resolve a forwarded shot against its ring. `payload` carries the edge-measured durations (`{ cmd, reach, rewindAge, detect? }`). */
	onShoot?: (wireTopic: string, identity: string, originInstance: string, payload: unknown) => void;
}

/**
 * The cluster coordinator for server-authoritative smooth entities,
 * implementing the realtime `SmoothCluster` contract with
 * `ownershipVersion: 1`. It forwards a topic's commands to the single instance
 * that owns the topic's tick, relays that owner's broadcasts/acks/sync replies
 * back to every instance's local clients, and grants tick ownership to one
 * instance per topic as an epoch-numbered Redis lease. Authoritative output is
 * published only while the tenure it names is live, checked by Redis when the
 * write executes. A cell topic (`__smoothcell:<name>#<cell>`) shares the lease
 * of `__smooth:<name>`.
 */
export interface SmoothCluster {
	/** The realtime `SmoothCluster` contract version this coordinator implements. */
	readonly ownershipVersion: 1;
	/** This instance's relay identity (random per coordinator, never reused). */
	readonly instanceId: string;
	/** Register the inbound handlers and start the relay subscriber (once). Owner frames without a valid epoch are dropped. */
	onMessage(handlers: SmoothClusterHandlers): void;
	/** Forward a client's command batch to the topic's owner (fire-and-forget, one envelope). */
	relayCommand(wireTopic: string, identity: string, originInstance: string, batch: unknown[]): void;
	/** Forward a client's shot to the topic's owner (fire-and-forget; the hit rides the owner's event broadcast back). `payload` carries edge-measured durations, never an absolute stamp. */
	relayShoot(wireTopic: string, shooterIdentity: string, originInstance: string, payload: unknown): void;
	/** Ask the topic's owner for the entity catalog (correlation request answered via `sendSyncReply`). */
	requestSync(wireTopic: string, identity: string, originInstance: string, corr: string): void;
	/** Answer a sync request with the catalog, targeted at the requester; sent only while tenure `epoch` is live. */
	sendSyncReply(wireTopic: string, corr: string, toInstance: string, payload: unknown, epoch: SmoothOwnershipEpoch): void;
	/** Relay one of the owner's broadcasts (update / event / remove) to every other instance; sent only while tenure `epoch` is live. */
	relayBroadcast(wireTopic: string, event: string, data: unknown, excludeIdentity: string | undefined, seq: number, epoch: SmoothOwnershipEpoch): void;
	/** Relay an ack to the single instance the commanding client is on; sent only while tenure `epoch` is live. */
	relayAck(wireTopic: string, identity: string, toInstance: string, payload: unknown, epoch: SmoothOwnershipEpoch): void;
	/** Tell the owner a client left so it drops the surrogate and broadcasts the removal. */
	relayLeave(wireTopic: string, identity: string, originInstance: string): void;
	/**
	 * Become (or stay) the topic's tick owner. Pass the held epoch, or `null`
	 * when the caller holds no tenure. A matching live lease continues under
	 * the same epoch with the time left on the lease. A new tenure gets a
	 * greater epoch even when this instance's old lease is still live.
	 * Without `heldEpoch`, the coordinator infers whether a tenure is held.
	 * Resolves null when another instance holds the lease or the reply arrives
	 * too late. Rejects on a Redis error, which never grants ownership.
	 */
	acquireOwner(wireTopic: string, heldEpoch?: SmoothOwnershipEpoch | null): Promise<SmoothOwnershipLease | null>;
	/**
	 * Extend this instance's live tenure `epoch`. Resolves the same epoch when
	 * it was still live, null when it expired or was replaced; an expired lease
	 * is never recreated. Rejects on a Redis error.
	 */
	renewOwner(wireTopic: string, epoch: SmoothOwnershipEpoch): Promise<SmoothOwnershipLease | null>;
	/**
	 * Release this instance's tenure `epoch` so a sibling takes over within a
	 * renew cycle. Never frees another tenure. Best-effort: never throws;
	 * resolves true when released, false otherwise.
	 */
	releaseOwner(wireTopic: string, epoch: SmoothOwnershipEpoch): Promise<boolean>;
	/**
	 * Diagnostic read of the topic's current owner instance id. Best-effort:
	 * never throws; resolves null when unowned or on error.
	 */
	currentOwner(wireTopic: string): Promise<string | null>;
	/**
	 * Persist a topic's catalog as its warm-handoff snapshot, only while tenure
	 * `epoch` is live. Best-effort and fire-and-forget: breaker-guarded, never
	 * throws, expires after `snapshotTtlMs`.
	 */
	writeSnapshot(wireTopic: string, payload: unknown, epoch: SmoothOwnershipEpoch): Promise<void>;
	/**
	 * Read a topic's warm-handoff snapshot (the catalog the last live owner
	 * persisted), or null when absent / on error. A fresh owner calls it on
	 * acquire to seed entities from their last state instead of `initial`.
	 */
	readSnapshot(wireTopic: string): Promise<unknown>;
	/** Tear down the relay subscriber and drop queued relays. Idempotent. */
	destroy(): void;
}

/**
 * Create the cluster coordinator for `live.smooth`. Attach it as
 * `platform.smooth = createSmoothCluster(client)` (the same wiring as the other
 * Redis plugins); `bus.wrap` forwards it and the realtime layer detects
 * `platform.smooth` to route ownership / command-forward / broadcast-relay
 * through it. Requires `svelte-realtime >= 0.6.0-next.92`. Without it,
 * `live.smooth` runs single-instance (correct only when every client of a topic
 * lands on one instance).
 */
export function createSmoothCluster(client: RedisClient, options?: SmoothClusterOptions): SmoothCluster;
