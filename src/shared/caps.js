/**
 * Bounded-by-default capacity caps for svelte-adapter-uws-extensions.
 *
 * Single source of truth for every Map / Set / Array of factory-or-module-
 * level scope. Mirrors the adapter's `files/utils.js` capacity-cap pattern,
 * scaled one tier up: where the adapter caps per-connection at 1M, we cap
 * per-instance at 10M (an instance can hold ~1M concurrent uWS connections
 * with ~10 entries of state per connection on average). Cluster-wide warn-
 * only caps land at 100M, beyond which the in-memory index itself becomes
 * a real memory concern (~3.2GB on each instance maintaining the index).
 *
 * Smaller structural caps (Redis duplicates, task handlers, breaker
 * listeners, aggregator instances) stay in their natural ballpark because
 * they are configuration / wiring limits, not state-driven growth.
 *
 * @module svelte-adapter-uws-extensions/shared/caps
 */

// - Per-instance state caps -------------------------------------------------
// Maps / Sets that grow with local connections, local subscriptions, or
// local in-flight operations. One instance's worth of state. Reject-new on
// saturation (or evict-with-flush for throttle/debounce-shaped buffers).

/** Sessions tracked by the connection registry on this instance. */
export const MAX_REGISTRY_SESSIONS_PER_INSTANCE = 10_000_000;

/** In-flight `registry.request(...)` calls awaiting a reply. */
export const MAX_REGISTRY_PENDING_REQUESTS = 10_000_000;

/** Push channel hash slots cached by each Redis Cluster connection registry. */
export const MAX_REGISTRY_PUSH_SLOT_CACHE_INSTANCES = 4_096;

/** Topics this instance follows on the sharded bus. */
export const MAX_SHARDED_BUS_TOPICS = 10_000_000;

/** Local ws entries tracked by `createPresence`. */
export const MAX_PRESENCE_WS = 10_000_000;

/** Local topics tracked by `createPresence`. */
export const MAX_PRESENCE_TOPICS = 10_000_000;

/** Local ws entries tracked by `createCursor`. */
export const MAX_CURSOR_WS = 10_000_000;

/** Local topics tracked by `createCursor`. */
export const MAX_CURSOR_TOPICS = 10_000_000;

/** Topic hash slots cached by each Redis Cluster cursor tracker. */
export const MAX_CURSOR_RELAY_SLOT_CACHE_TOPICS = 4_096;

/** Cursor rooms one instance goes on following after its last user left. Oldest dropped. */
export const MAX_CURSOR_UNUSED_ROOMS = 4_096;

/** Local member entries tracked by `createGroups`. */
export const MAX_GROUPS_LOCAL_MEMBERS = 10_000_000;

/** Worker controllers spawned by the task runner harness. */
export const MAX_WORKER_CONTROLLERS = 10_000_000;

// - Cluster-wide warn-only caps ---------------------------------------------
// Maps that mirror cluster-wide cardinality (every user across every
// instance, etc). Eviction would corrupt routing, so saturation is warn-only:
// a single structured `console.warn` fires the first time the cap is crossed
// so ops can identify the leak shape before OOM.

/** Cluster-wide userId -> instanceId index for `registry.sendTo(...)`. */
export const MAX_REGISTRY_USER_INDEX = 100_000_000;

/** Per-attribute-key bucket size in the registry secondary index. */
export const MAX_REGISTRY_INDEX_VALUES_PER_KEY = 10_000_000;

/** Local presence ws*topic*key tuples. */
export const MAX_PRESENCE_TOPIC_KEY_INDEX = 100_000_000;

/** Sync-only presence subscribers. */
export const MAX_PRESENCE_SYNC_OBSERVERS = 1_000_000;

/** In-flight HGETALL coalesce on the presence module. */
export const MAX_PRESENCE_INFLIGHT_HGETALL = 1_000_000;

/** Recent erasure fingerprints protecting active presence channels from late frames. */
export const MAX_PRESENCE_RECENT_ERASURES = 1_000_000;

/** Leaves one presence tracker keeps to send again after Redis did not answer. */
export const MAX_PRESENCE_UNANSWERED_LEAVES = 100_000;

/** Members of other workers one presence tracker looks up in Redis at a time. */
export const MAX_PRESENCE_MEMBER_CHECKS = 10_000;

/** Per-topic dirty cursor entries before flush-and-evict. */
export const MAX_CURSOR_DIRTY_PER_TOPIC = 1_000_000;

// - Structural caps ---------------------------------------------------------
// Configuration / wiring limits, not state-driven. Smaller numbers because
// the legitimate scale is genuinely smaller (a Node process should never
// have 1K distinct ioredis duplicate connections; a deployment should never
// have 10K named task handlers).

/** ioredis `client.duplicate()` connections owned by one client wrapper. */
export const MAX_REDIS_DUPLICATES_PER_CLIENT = 1_000;
// Per connection, including commands queued during initial connection setup.
export const MAX_REDIS_QUEUED_COMMANDS = 4_096;

/** Lock and idempotency releases that wait for another attempt. */
export const MAX_PENDING_RELEASES = 1_000;

/** Sibling instances broadcasting on the publish-rate aggregator channel. */
export const MAX_AGGREGATOR_REMOTE_INSTANCES = 10_000;

/**
 * Bound on the slice/subs entries accepted from ONE remote instance per
 * envelope (publish-rate aggregation). A legitimate instance contributes
 * at most topN entries; anything larger is a foreign-publisher stuffing
 * attempt.
 */
export const MAX_REMOTE_SLICE_ENTRIES = 1_000;

/**
 * Topics whose epoch a replay store memoizes (`epochCache`, per store).
 * Sized against what a deployment legitimately memoizes, not against what
 * a Map can hold: authorized resume topics and public epoch reads can still
 * introduce client-influenced names at roughly 115 bytes each, so a
 * ten-million bound would permit a gigabyte of resident growth and bound
 * nothing that matters. Eviction is least-recently-used.
 */
export const MAX_REPLAY_EPOCH_CACHE_TOPICS = 50_000;

/**
 * A replay read refreshes its topic's last use (the `maxTopics` recency) at
 * most this often per topic per process, so a resume storm costs one stamp
 * per topic per minute rather than one per read.
 */
export const REPLAY_READ_USE_INTERVAL_MS = 60_000;

/**
 * Topics accepted from ONE client resume frame (`lastSeenSeqs`). A legit
 * reconnect presents the topics it actually subscribed to; thousands of
 * forged topics is a pre-authorization resource-growth attempt.
 */
export const MAX_RESUME_TOPICS = 10_000;

/**
 * Default JSON byte cap on a single stored payload: task input, task
 * result, persisted error, and replay data. The idempotency stores have
 * capped committed results at this figure since they shipped; the rest of
 * the stores are held to the same number so one client-sized payload
 * cannot write an arbitrarily large row (disk growth, plus the read-back
 * amplification of replay()).
 */
export const MAX_STORE_PAYLOAD_BYTES = 256 * 1024;

/** `register(name, handler)` entries on the task runner. */
export const MAX_TASK_HANDLERS = 10_000;

/** `breaker.subscribe(handler)` listeners on a single breaker. */
export const MAX_BREAKER_LISTENERS = 10_000;

/**
 * Distinct per-key state slots on a single breaker (the default `''` global key
 * plus one per caller-supplied key, e.g. a tenant). A backstop against unbounded
 * growth if a caller ever keys the breaker by an untrusted/unbounded value; the
 * intended key sources (tenant ids) are bounded well below this.
 */
export const MAX_BREAKER_KEYS = 10_000;

/**
 * Defense-in-depth cap on the idempotency-store key after framework-level
 * namespacing. Matches the worst-case `rpc:<path>:<256-char-user-key>` /
 * `task:<name>:<256-char-user-key>` shape with headroom; framework
 * boundaries (realtime `live.idempotent`, extensions `tasks.run`) cap the
 * user-supplied portion at 256.
 */
export const MAX_IDEMPOTENCY_KEY_LENGTH = 1024;

/** Leave room for the pending lease, result lifetime and server epoch in exact milliseconds. */
export const MAX_IDEMPOTENCY_TTL_SECONDS = Math.floor(Number.MAX_SAFE_INTEGER / 4000);

/** Commands written in one independent Redis pipeline. */
export const MAX_REDIS_PIPELINE_COMMANDS = 256;
/** Concurrent independent pipelines or routed commands per Redis client. */
export const MAX_REDIS_INFLIGHT_BATCHES = 8;
