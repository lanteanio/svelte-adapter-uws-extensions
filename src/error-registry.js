/**
 * Stable search keys for operator-facing extension failures. messagePrefix is
 * the invariant beginning of the text an operator sees - for a diagnostic
 * emission the whole line head up to and including the message - and
 * problemPrefix is the message alone, which is what an emitter passes on.
 * Dynamic user ids, timeouts, and backend details follow them at runtime.
 *
 * `emission` says which shape the runtime actually produces, because they
 * differ and a prefix that never appears in a log is worse than no prefix:
 *
 * - `thrown`  - an Error message with no diagnostic line around it; the text
 *               carries the stable ID tag and an absolute help link.
 * - `direct`  - emitRegisteredFailure(), a canonical diagnostic line whose
 *               component, event, severity, and message all come from the
 *               entry; messagePrefix is derived from them, so the emitted
 *               line and the indexed key are one thing.
 * - `head`    - only the line head is invariant; severity and message vary by
 *               call site, so the prefix stops where the variation begins.
 * - `console` - a plain console line with no diagnostic head, printed through
 *               extensionsConsoleLine() so the emitted text IS the registry's
 *               prefix plus the call-site detail and the stable ID tag. These
 *               are the last-resort lines the diagnostic pipeline prints about
 *               itself when it cannot render or deliver a record.
 *
 * @module svelte-adapter-uws-extensions/error-registry
 */

const HEAD = '[lantean/diagnostic source=svelte-adapter-uws-extensions component=';

export const EXTENSIONS_ERROR_IDS = Object.freeze({
	REGISTRY_REQUEST_TARGET: 'EXTENSIONS-ERR-REGISTRY-REQUEST-TARGET',
	REGISTRY_REQUEST_EVENT: 'EXTENSIONS-ERR-REGISTRY-REQUEST-EVENT',
	REGISTRY_REQUEST_OFFLINE: 'EXTENSIONS-ERR-REGISTRY-REQUEST-OFFLINE',
	REGISTRY_REQUEST_LOOKUP: 'EXTENSIONS-ERR-REGISTRY-REQUEST-LOOKUP',
	REGISTRY_REQUEST_PENDING: 'EXTENSIONS-ERR-REGISTRY-REQUEST-PENDING',
	REGISTRY_REQUEST_TIMEOUT: 'EXTENSIONS-ERR-REGISTRY-REQUEST-TIMEOUT',
	REGISTRY_SESSION_TARGET: 'EXTENSIONS-ERR-REGISTRY-SESSION-TARGET',
	REGISTRY_SESSION_EVENT: 'EXTENSIONS-ERR-REGISTRY-SESSION-EVENT',
	REGISTRY_SESSION_OFFLINE: 'EXTENSIONS-ERR-REGISTRY-SESSION-OFFLINE',
	REGISTRY_SESSION_LOOKUP: 'EXTENSIONS-ERR-REGISTRY-SESSION-LOOKUP',
	REGISTRY_SESSION_PENDING: 'EXTENSIONS-ERR-REGISTRY-SESSION-PENDING',
	REGISTRY_SESSION_TIMEOUT: 'EXTENSIONS-ERR-REGISTRY-SESSION-TIMEOUT',
	REGISTRY_SEND_TARGET: 'EXTENSIONS-ERR-REGISTRY-SEND-TARGET',
	REGISTRY_SEND_COALESCED_TARGET: 'EXTENSIONS-ERR-REGISTRY-SEND-COALESCED-TARGET',
	CIRCUIT_OPEN: 'EXTENSIONS-ERR-CIRCUIT-OPEN',
	CAPABILITY_COOKIE_METRICS: 'EXTENSIONS-ERR-CAPABILITY-COOKIE-METRICS',
	POSTGRES_POOL_IDLE_CLIENT: 'EXTENSIONS-ERR-POSTGRES-POOL-IDLE-CLIENT',
	POSTGRES_POOL_METRICS: 'EXTENSIONS-ERR-POSTGRES-POOL-METRICS',
	POSTGRES_TRANSACTION_CLIENT: 'EXTENSIONS-ERR-POSTGRES-TRANSACTION-CLIENT',
	POSTGRES_MIGRATIONS_TRANSACTION_POOLER: 'EXTENSIONS-ERR-POSTGRES-MIGRATIONS-TRANSACTION-POOLER',
	POSTGRES_NOTIFY_PAYLOAD_NEAR_LIMIT: 'EXTENSIONS-ERR-POSTGRES-NOTIFY-PAYLOAD-NEAR-LIMIT',
	POSTGRES_NOTIFY_PARSE: 'EXTENSIONS-ERR-POSTGRES-NOTIFY-PARSE',
	POSTGRES_TASKS_STATE_LISTENER: 'EXTENSIONS-ERR-POSTGRES-TASKS-STATE-LISTENER',
	POSTGRES_TASKS_OUTCOME: 'EXTENSIONS-ERR-POSTGRES-TASKS-OUTCOME',
	POSTGRES_TASKS_RESULT_CACHE: 'EXTENSIONS-ERR-POSTGRES-TASKS-RESULT-CACHE',
	FORGET_JOB_EVICTED: 'EXTENSIONS-ERR-FORGET-JOB-EVICTED',
	FORGET_JOB_MAINTENANCE: 'EXTENSIONS-ERR-FORGET-JOB-MAINTENANCE',
	CLOCK_SKEW_SAMPLE: 'EXTENSIONS-ERR-CLOCK-SKEW-SAMPLE',
	CLOCK_SAMPLE: 'EXTENSIONS-ERR-CLOCK-SAMPLE',
	CLOCK_NTP_SAMPLE: 'EXTENSIONS-ERR-CLOCK-NTP-SAMPLE',
	CLOCK_LEADER_OFFSET: 'EXTENSIONS-ERR-CLOCK-LEADER-OFFSET',
	BREAKER_CALLBACK: 'EXTENSIONS-ERR-BREAKER-CALLBACK',
	CLOCK_LEADER_PROMISE: 'EXTENSIONS-ERR-CLOCK-LEADER-PROMISE',
	CURSOR_SUBSCRIBER: 'EXTENSIONS-ERR-CURSOR-SUBSCRIBER',
	CURSOR_INPUT_DROPPED: 'EXTENSIONS-ERR-CURSOR-INPUT-DROPPED',
	REDIS_AUTH_PASSWORDLESS_DEFAULT: 'EXTENSIONS-ERR-REDIS-AUTH-PASSWORDLESS-DEFAULT',
	REDIS_REPLAY_INPUT_DROPPED: 'EXTENSIONS-ERR-REDIS-REPLAY-INPUT-DROPPED',
	REDIS_REPLAY_STREAM_INPUT_DROPPED: 'EXTENSIONS-ERR-REDIS-REPLAY-STREAM-INPUT-DROPPED',
	CURSOR_CLEANUP: 'EXTENSIONS-ERR-CURSOR-CLEANUP',
	CURSOR_FLUSH: 'EXTENSIONS-ERR-CURSOR-FLUSH',
	GROUPS_JOIN_HOOK: 'EXTENSIONS-ERR-GROUPS-JOIN-HOOK',
	GROUPS_EVENT_HOOK: 'EXTENSIONS-ERR-GROUPS-EVENT-HOOK',
	GROUPS_META_INITIALIZE: 'EXTENSIONS-ERR-GROUPS-META-INITIALIZE',
	GROUPS_HEARTBEAT: 'EXTENSIONS-ERR-GROUPS-HEARTBEAT',
	GROUPS_SUBSCRIBER: 'EXTENSIONS-ERR-GROUPS-SUBSCRIBER',
	LEADER_TICK: 'EXTENSIONS-ERR-LEADER-TICK',
	LEADER_READ_CURRENT: 'EXTENSIONS-ERR-LEADER-READ-CURRENT',
	LEADER_RELEASE: 'EXTENSIONS-ERR-LEADER-RELEASE',
	LEADER_CLAIM: 'EXTENSIONS-ERR-LEADER-CLAIM',
	PRESENCE_KEYSPACE_SUBSCRIBER: 'EXTENSIONS-ERR-PRESENCE-KEYSPACE-SUBSCRIBER',
	PRESENCE_KEYSPACE_SUBSCRIBE: 'EXTENSIONS-ERR-PRESENCE-KEYSPACE-SUBSCRIBE',
	PRESENCE_KEYSPACE_RECONCILE: 'EXTENSIONS-ERR-PRESENCE-KEYSPACE-RECONCILE',
	PRESENCE_KEYSPACE_EVENTS_OFF: 'EXTENSIONS-ERR-PRESENCE-KEYSPACE-EVENTS-OFF',
	PRESENCE_SUBSCRIBER: 'EXTENSIONS-ERR-PRESENCE-SUBSCRIBER',
	PRESENCE_HEARTBEAT_PUBLISH: 'EXTENSIONS-ERR-PRESENCE-HEARTBEAT-PUBLISH',
	PUBLISH_ON_COMMIT: 'EXTENSIONS-ERR-PUBLISH-ON-COMMIT',
	PUBLISH_RATE_SUBSCRIBER: 'EXTENSIONS-ERR-PUBLISH-RATE-SUBSCRIBER',
	PUBLISH_RATE_LISTENER: 'EXTENSIONS-ERR-PUBLISH-RATE-LISTENER',
	RATELIMIT_PROXY_COLLAPSE: 'EXTENSIONS-ERR-RATELIMIT-PROXY-COLLAPSE',
	REGISTRY_SUBSCRIBER: 'EXTENSIONS-ERR-REGISTRY-SUBSCRIBER',
	SHARDED_SUBSCRIBER: 'EXTENSIONS-ERR-SHARDED-SUBSCRIBER',
	SHARDED_SUBSCRIBER_ENDED: 'EXTENSIONS-ERR-SHARDED-SUBSCRIBER-ENDED',
	SHARDED_CHANNEL_RECONCILE: 'EXTENSIONS-ERR-SHARDED-CHANNEL-RECONCILE',
	SHARDED_RECONCILE: 'EXTENSIONS-ERR-SHARDED-RECONCILE',
	SHARDED_HEALTH_CHANNEL: 'EXTENSIONS-ERR-SHARDED-HEALTH-CHANNEL',
	PUBSUB_ENVELOPE_OVERSIZED: 'EXTENSIONS-ERR-PUBSUB-ENVELOPE-OVERSIZED',
	TOPIC_BROADCAST_ENVELOPE_OVERSIZED: 'EXTENSIONS-ERR-TOPIC-BROADCAST-ENVELOPE-OVERSIZED',
	PUBSUB_TRACE_OMITTED: 'EXTENSIONS-ERR-PUBSUB-TRACE-OMITTED',
	SHARDED_TRACE_OMITTED: 'EXTENSIONS-ERR-SHARDED-TRACE-OMITTED',
	REDIS_REPLAY_STORAGE_FALLBACK: 'EXTENSIONS-ERR-REDIS-REPLAY-STORAGE-FALLBACK',
	REDIS_REPLAY_STREAM_STORAGE_FALLBACK: 'EXTENSIONS-ERR-REDIS-REPLAY-STREAM-STORAGE-FALLBACK',
	POSTGRES_REPLAY_STORAGE_FALLBACK: 'EXTENSIONS-ERR-POSTGRES-REPLAY-STORAGE-FALLBACK',
	REDIS_REPLAY_RETENTION_UNBOUNDED: 'EXTENSIONS-ERR-REDIS-REPLAY-RETENTION-UNBOUNDED',
	REDIS_REPLAY_STREAM_RETENTION_UNBOUNDED: 'EXTENSIONS-ERR-REDIS-REPLAY-STREAM-RETENTION-UNBOUNDED',
	POSTGRES_REPLAY_RETENTION_UNBOUNDED: 'EXTENSIONS-ERR-POSTGRES-REPLAY-RETENTION-UNBOUNDED',
	REDIS_REPLAY_TOPICS_OVER_CAP: 'EXTENSIONS-ERR-REDIS-REPLAY-TOPICS-OVER-CAP',
	REDIS_REPLAY_DROPPED_TOPICS_IN_USE: 'EXTENSIONS-ERR-REDIS-REPLAY-DROPPED-TOPICS-IN-USE',
	POSTGRES_REPLAY_TOPICS_OVER_CAP: 'EXTENSIONS-ERR-POSTGRES-REPLAY-TOPICS-OVER-CAP',
	POSTGRES_REPLAY_DROPPED_TOPICS_IN_USE: 'EXTENSIONS-ERR-POSTGRES-REPLAY-DROPPED-TOPICS-IN-USE',
	REPLAY_LOST_TOPICS_OVER_CAP: 'EXTENSIONS-ERR-REPLAY-LOST-TOPICS-OVER-CAP',
	REDIS_DEAD_LETTER_RETENTION_UNBOUNDED: 'EXTENSIONS-ERR-REDIS-DEAD-LETTER-RETENTION-UNBOUNDED',
	POSTGRES_DEAD_LETTER_RETENTION_UNBOUNDED: 'EXTENSIONS-ERR-POSTGRES-DEAD-LETTER-RETENTION-UNBOUNDED',
	RATELIMIT_STORE_FLOOR: 'EXTENSIONS-ERR-RATELIMIT-STORE-FLOOR',
	COMPOSITE_RATELIMIT_STORE_FLOOR: 'EXTENSIONS-ERR-COMPOSITE-RATELIMIT-STORE-FLOOR',
	PRESENCE_ENVELOPE_OVERSIZED: 'EXTENSIONS-ERR-PRESENCE-ENVELOPE-OVERSIZED',
	PUBLISH_RATE_REMOTE_CAP: 'EXTENSIONS-ERR-PUBLISH-RATE-REMOTE-CAP',
	REGISTRY_INDEX_BUCKET: 'EXTENSIONS-ERR-REGISTRY-INDEX-BUCKET',
	REGISTRY_USER_INDEX: 'EXTENSIONS-ERR-REGISTRY-USER-INDEX',
	REGISTRY_ID_INVALID: 'EXTENSIONS-ERR-REGISTRY-ID-INVALID',
	SESSION_UPGRADE_ANSWER: 'EXTENSIONS-ERR-SESSION-UPGRADE-ANSWER',
	RELAY_EXPIRED: 'EXTENSIONS-ERR-RELAY-EXPIRED',
	PUBSUB_RELAY_BURST: 'EXTENSIONS-ERR-PUBSUB-RELAY-BURST',
	PUBSUB_SYSTEM_CHANNEL_REFUSED: 'EXTENSIONS-ERR-PUBSUB-SYSTEM-CHANNEL-REFUSED',
	SHARDED_RELAY_BURST: 'EXTENSIONS-ERR-SHARDED-RELAY-BURST',
	PUBSUB_RELAY_CODEC_FAILED: 'EXTENSIONS-ERR-PUBSUB-RELAY-CODEC-FAILED',
	SHARDED_RELAY_CODEC_FAILED: 'EXTENSIONS-ERR-SHARDED-RELAY-CODEC-FAILED',
	REDIS_DUPLICATES: 'EXTENSIONS-ERR-REDIS-DUPLICATES',
	SMOOTH_OWNER_FALLBACK: 'EXTENSIONS-ERR-SMOOTH-OWNER-FALLBACK',
	SMOOTH_EPOCH_MISSING: 'EXTENSIONS-ERR-SMOOTH-EPOCH-MISSING',
	SMOOTH_LEASE_FAILED: 'EXTENSIONS-ERR-SMOOTH-LEASE-FAILED',
	SMOOTH_RELAY_BACKLOG: 'EXTENSIONS-ERR-SMOOTH-RELAY-BACKLOG',
	SMOOTH_ROOM_UNLISTED: 'EXTENSIONS-ERR-SMOOTH-ROOM-UNLISTED',
	SMOOTH_COMMANDS_DROPPED: 'EXTENSIONS-ERR-SMOOTH-COMMANDS-DROPPED',
	SMOOTH_SHOTS_DROPPED: 'EXTENSIONS-ERR-SMOOTH-SHOTS-DROPPED',
	RESUME_TOPICS_TRUNCATED: 'EXTENSIONS-ERR-RESUME-TOPICS-TRUNCATED',
	RESUME_REPLAY_FAILED: 'EXTENSIONS-ERR-RESUME-REPLAY-FAILED',
	PROMETHEUS_SERIES_CAP: 'EXTENSIONS-ERR-PROMETHEUS-SERIES-CAP',
	HEALTH_POLICY: 'EXTENSIONS-ERR-HEALTH-POLICY',
	PROMETHEUS_COLLECTOR: 'EXTENSIONS-ERR-PROMETHEUS-COLLECTOR',
	POSTGRES_TASKS_SWEEP: 'EXTENSIONS-ERR-POSTGRES-TASKS-SWEEP',
	POSTGRES_BACKGROUND_QUEUE_SAMPLE: 'EXTENSIONS-ERR-POSTGRES-BACKGROUND-QUEUE-SAMPLE',
	REDIS_CLIENT: 'EXTENSIONS-ERR-REDIS-CLIENT',
	REDIS_START_WAITING: 'EXTENSIONS-ERR-REDIS-START-WAITING',
	REDIS_RESUBSCRIBE: 'EXTENSIONS-ERR-REDIS-RESUBSCRIBE',
	REDIS_SUBSCRIBER_INTERRUPTED: 'EXTENSIONS-ERR-REDIS-SUBSCRIBER-INTERRUPTED',
	REDIS_SUBSCRIBER_SILENT: 'EXTENSIONS-ERR-REDIS-SUBSCRIBER-SILENT',
	REDIS_SUBSCRIBER_UNREACHABLE: 'EXTENSIONS-ERR-REDIS-SUBSCRIBER-UNREACHABLE',
	PUBSUB_SUBSCRIBER: 'EXTENSIONS-ERR-PUBSUB-SUBSCRIBER',
	PUBSUB_ACTIVATION: 'EXTENSIONS-ERR-PUBSUB-ACTIVATION',
	PUBSUB_SUBSCRIBE: 'EXTENSIONS-ERR-PUBSUB-SUBSCRIBE',
	PUBSUB_SUBSCRIBER_ENDED: 'EXTENSIONS-ERR-PUBSUB-SUBSCRIBER-ENDED',
	CRDT_SUBSCRIBER: 'EXTENSIONS-ERR-CRDT-SUBSCRIBER',
	CRDT_HANDLER: 'EXTENSIONS-ERR-CRDT-HANDLER',
	CRDT_VERSION: 'EXTENSIONS-ERR-CRDT-VERSION',
	REVOCATION_HISTORY_LOST: 'EXTENSIONS-ERR-REVOCATION-HISTORY-LOST',
	REVOCATION_TRACKED_FULL: 'EXTENSIONS-ERR-REVOCATION-TRACKED-FULL',
	AGGREGATE_GENERATION_CONNECTION: 'EXTENSIONS-ERR-AGGREGATE-GENERATION-CONNECTION',
	CRDT_SUBSCRIBE: 'EXTENSIONS-ERR-CRDT-SUBSCRIBE',
	SMOOTH_SUBSCRIBE: 'EXTENSIONS-ERR-SMOOTH-SUBSCRIBE',
	TOPIC_BROADCAST_SUBSCRIBE: 'EXTENSIONS-ERR-TOPIC-BROADCAST-SUBSCRIBE',
	CURSOR_SUBSCRIBE: 'EXTENSIONS-ERR-CURSOR-SUBSCRIBE',
	SMOOTH_SUBSCRIBER: 'EXTENSIONS-ERR-SMOOTH-SUBSCRIBER',
	SMOOTH_HANDLER: 'EXTENSIONS-ERR-SMOOTH-HANDLER',
	TOPIC_BROADCAST_SUBSCRIBER: 'EXTENSIONS-ERR-TOPIC-BROADCAST-SUBSCRIBER',
	POSTGRES_NOTIFY_CONNECTION: 'EXTENSIONS-ERR-POSTGRES-NOTIFY-CONNECTION',
	POSTGRES_NOTIFY_START_WAITING: 'EXTENSIONS-ERR-POSTGRES-NOTIFY-START-WAITING',
	POSTGRES_NOTIFY_GAP_TOPICS: 'EXTENSIONS-ERR-POSTGRES-NOTIFY-GAP-TOPICS',
	POSTGRES_TASKS_WORKER_FILE: 'EXTENSIONS-ERR-POSTGRES-TASKS-WORKER-FILE',
	FORGET_USER_ID_INVALID: 'EXTENSIONS-ERR-FORGET-USER-ID-INVALID',
	SINK_FAILED: 'EXTENSIONS-ERR-SINK-FAILED',
	INVARIANT: 'EXTENSIONS-ERR-INVARIANT',
	DIAGNOSTIC_RECORD_SHAPE: 'EXTENSIONS-ERR-DIAGNOSTIC-RECORD-SHAPE',
	DIAGNOSTIC_RENDER_COLLAPSE: 'EXTENSIONS-ERR-DIAGNOSTIC-RENDER-COLLAPSE',
	DIAGNOSTIC_CONSOLE_WRITE: 'EXTENSIONS-ERR-DIAGNOSTIC-CONSOLE-WRITE',
	DIAGNOSTIC_SINK_NOTICE: 'EXTENSIONS-ERR-DIAGNOSTIC-SINK-NOTICE'
});

const REGISTRY_HELP = 'https://svti.me/registry-index';
const REDIS_RECONNECTS = 'The Redis client owns reconnection; this handler records the failure.';

function definition(entry) {
	return Object.freeze({
		code: null,
		component: null,
		severity: null,
		problemPrefix: null,
		dataClass: null,
		link: null,
		...entry,
		sources: Object.freeze(entry.sources),
		help: 'docs/errors.md#' + entry.anchor
	});
}

function thrown(entry) {
	return definition({ ...entry, emission: 'thrown' });
}

/** Builds the invariant head of a directly-emitted diagnostic line. */
function lineHead(component, event, severity) {
	return HEAD + component + ' event=' + event + ' severity=' + severity + '] ';
}

function direct(entry) {
	return definition({
		...entry,
		emission: 'direct',
		messagePrefix: lineHead(entry.component, entry.event, entry.severity) + entry.problemPrefix
	});
}

function consoleLine(entry) {
	return definition({ ...entry, emission: 'console' });
}

export const EXTENSIONS_ERROR_REGISTRY = Object.freeze([
	thrown({
		id: EXTENSIONS_ERROR_IDS.REGISTRY_REQUEST_TARGET, link: REGISTRY_HELP,
		event: 'registry.request.invalid-target',
		messagePrefix: 'registry.request: target must be a non-empty userId string',
		cause: 'request() received an empty or non-string user identifier.',
		consequence: 'The request is rejected before registry or network work begins.',
		automaticRecovery: 'None; invalid input is not retried.',
		nextAction: 'Pass the canonical non-empty user ID recorded by the registry identify callback.',
		sources: ['src/redis/registry.js'], anchor: 'extensions-err-registry-request-target'
	}),
	thrown({
		id: EXTENSIONS_ERROR_IDS.REGISTRY_REQUEST_EVENT, link: REGISTRY_HELP,
		event: 'registry.request.invalid-event',
		messagePrefix: 'registry.request: event must be a non-empty string',
		cause: 'request() received an empty or non-string event name.',
		consequence: 'The request is rejected before registry or network work begins.',
		automaticRecovery: 'None; invalid input is not retried.',
		nextAction: 'Pass the non-empty client onRequest event name.',
		sources: ['src/redis/registry.js'], anchor: 'extensions-err-registry-request-event'
	}),
	thrown({
		id: EXTENSIONS_ERROR_IDS.REGISTRY_REQUEST_OFFLINE, link: REGISTRY_HELP, code: 'REGISTRY_TARGET_OFFLINE',
		event: 'registry.request.offline', messagePrefix: 'registry.request: target user is offline',
		cause: 'No live registry owner exists for the requested user, or its local socket has closed.',
		consequence: 'The request is not delivered and the caller promise rejects.',
		automaticRecovery: 'A new connection open registers an owner; a surviving local connection can restore an absent registration on its next heartbeat.',
		nextAction: 'Treat the user as offline and retry after a registry lookup confirms a live owner.',
		sources: ['src/redis/registry.js'], anchor: 'extensions-err-registry-request-offline'
	}),
	thrown({
		id: EXTENSIONS_ERROR_IDS.REGISTRY_REQUEST_LOOKUP, link: REGISTRY_HELP, code: 'REGISTRY_LOOKUP_FAILED',
		event: 'registry.request.lookup-failed', messagePrefix: 'registry.request: cannot tell whether the target user is offline, the lookup failed',
		cause: 'Redis did not answer the read of the registration, or the circuit breaker refused it, and this instance holds no socket of the user. The cause property carries the Redis error or the CircuitBrokenError.',
		consequence: 'The request is not delivered and the caller promise rejects. The user may be connected to another instance.',
		automaticRecovery: 'None for this call; later calls work again once Redis answers and the breaker admits them.',
		nextAction: 'Do not treat the user as offline. Ask again after a few seconds and check Redis and the breaker.',
		sources: ['src/redis/registry.js'], anchor: 'extensions-err-registry-request-lookup'
	}),
	thrown({
		id: EXTENSIONS_ERROR_IDS.REGISTRY_REQUEST_PENDING, link: REGISTRY_HELP, code: 'REGISTRY_PENDING_LIMIT',
		event: 'registry.request.pending-cap', messagePrefix: 'registry.request: pending requests exceeded ',
		cause: 'This instance reached its bounded number of cluster requests awaiting replies.',
		consequence: 'The new request is rejected so pending memory remains bounded.',
		automaticRecovery: 'Capacity returns as existing pending requests settle.',
		nextAction: 'Apply caller backpressure and investigate slow or missing recipients before retrying.',
		sources: ['src/redis/registry.js'], anchor: 'extensions-err-registry-request-pending'
	}),
	thrown({
		id: EXTENSIONS_ERROR_IDS.REGISTRY_REQUEST_TIMEOUT, link: REGISTRY_HELP, code: 'REGISTRY_REQUEST_TIMEOUT',
		event: 'registry.request.timeout', messagePrefix: 'registry.request: timed out after ',
		cause: 'The remote owner did not return a reply inside the configured timeout.',
		consequence: 'The caller promise rejects while the remote operation outcome remains unknown.',
		automaticRecovery: 'None; automatic replay could duplicate the operation.',
		nextAction: 'Reconcile state or retry only through an idempotent operation.',
		sources: ['src/redis/registry.js'], anchor: 'extensions-err-registry-request-timeout'
	}),
	thrown({
		id: EXTENSIONS_ERROR_IDS.REGISTRY_SESSION_TARGET, link: REGISTRY_HELP,
		event: 'registry.request-session.invalid-target',
		messagePrefix: 'registry.requestSession: target must be a non-empty sessionId string',
		cause: 'requestSession() received an empty or non-string application session identifier.',
		consequence: 'The request is rejected before registry or network work begins.',
		automaticRecovery: 'None; invalid input is not retried.',
		nextAction: 'Pass the canonical non-empty session ID recorded by sessionIdentify.',
		sources: ['src/redis/registry.js'], anchor: 'extensions-err-registry-session-target'
	}),
	thrown({
		id: EXTENSIONS_ERROR_IDS.REGISTRY_SESSION_EVENT, link: REGISTRY_HELP,
		event: 'registry.request-session.invalid-event',
		messagePrefix: 'registry.requestSession: event must be a non-empty string',
		cause: 'requestSession() received an empty or non-string event name.',
		consequence: 'The request is rejected before registry or network work begins.',
		automaticRecovery: 'None; invalid input is not retried.',
		nextAction: 'Pass the non-empty client onRequest event name.',
		sources: ['src/redis/registry.js'], anchor: 'extensions-err-registry-session-event'
	}),
	thrown({
		id: EXTENSIONS_ERROR_IDS.REGISTRY_SESSION_OFFLINE, link: REGISTRY_HELP, code: 'REGISTRY_TARGET_OFFLINE',
		event: 'registry.request-session.offline', messagePrefix: 'registry.requestSession: target session is offline',
		cause: 'No live registry owner exists for the requested application session, or its socket has closed.',
		consequence: 'The request is not delivered and the caller promise rejects.',
		automaticRecovery: 'None; the registry waits for a future connection open event.',
		nextAction: 'Treat the session as offline and retry only after a new registry open event.',
		sources: ['src/redis/registry.js'], anchor: 'extensions-err-registry-session-offline'
	}),
	thrown({
		id: EXTENSIONS_ERROR_IDS.REGISTRY_SESSION_LOOKUP, link: REGISTRY_HELP, code: 'REGISTRY_LOOKUP_FAILED',
		event: 'registry.request-session.lookup-failed', messagePrefix: 'registry.requestSession: cannot tell whether the target session is offline, the lookup failed',
		cause: 'Redis did not answer the read of the session registration, or the circuit breaker refused it, and this instance holds no socket of the session. The cause property carries the Redis error or the CircuitBrokenError.',
		consequence: 'The request is not delivered and the caller promise rejects. The session may be connected to another instance.',
		automaticRecovery: 'None for this call; later calls work again once Redis answers and the breaker admits them.',
		nextAction: 'Do not treat the session as offline. Ask again after a few seconds and check Redis and the breaker.',
		sources: ['src/redis/registry.js'], anchor: 'extensions-err-registry-session-lookup'
	}),
	thrown({
		id: EXTENSIONS_ERROR_IDS.REGISTRY_SESSION_PENDING, link: REGISTRY_HELP, code: 'REGISTRY_PENDING_LIMIT',
		event: 'registry.request-session.pending-cap', messagePrefix: 'registry.requestSession: pending requests exceeded ',
		cause: 'This instance reached its bounded number of session-routed requests awaiting replies.',
		consequence: 'The new request is rejected so pending memory remains bounded.',
		automaticRecovery: 'Capacity returns as existing pending requests settle.',
		nextAction: 'Apply caller backpressure and investigate slow or missing recipients before retrying.',
		sources: ['src/redis/registry.js'], anchor: 'extensions-err-registry-session-pending'
	}),
	thrown({
		id: EXTENSIONS_ERROR_IDS.REGISTRY_SESSION_TIMEOUT, link: REGISTRY_HELP, code: 'REGISTRY_REQUEST_TIMEOUT',
		event: 'registry.request-session.timeout', messagePrefix: 'registry.requestSession: timed out after ',
		cause: 'The remote session owner did not return a reply inside the configured timeout.',
		consequence: 'The caller promise rejects while the remote operation outcome remains unknown.',
		automaticRecovery: 'None; automatic replay could duplicate the operation.',
		nextAction: 'Reconcile state or retry only through an idempotent operation.',
		sources: ['src/redis/registry.js'], anchor: 'extensions-err-registry-session-timeout'
	}),
	thrown({
		id: EXTENSIONS_ERROR_IDS.REGISTRY_SEND_TARGET, link: REGISTRY_HELP,
		event: 'registry.send.invalid-target',
		messagePrefix: 'registry.send: target must be a non-empty userId string',
		cause: 'send() received an empty or non-string user identifier.',
		consequence: 'Nothing is delivered locally or across the cluster; the call throws synchronously.',
		automaticRecovery: 'None; invalid input is not retried.',
		nextAction: 'Pass the canonical non-empty user ID recorded by the registry identify callback.',
		sources: ['src/redis/registry.js'], anchor: 'extensions-err-registry-send-target'
	}),
	thrown({
		id: EXTENSIONS_ERROR_IDS.REGISTRY_SEND_COALESCED_TARGET, link: REGISTRY_HELP,
		event: 'registry.send-coalesced.invalid-target',
		messagePrefix: 'registry.sendCoalesced: target must be a non-empty userId string',
		cause: 'sendCoalesced() received an empty or non-string user identifier.',
		consequence: 'Nothing is coalesced locally or across the cluster; the call throws synchronously.',
		automaticRecovery: 'None; invalid input is not retried.',
		nextAction: 'Pass the canonical non-empty user ID recorded by the registry identify callback.',
		sources: ['src/redis/registry.js'], anchor: 'extensions-err-registry-send-coalesced-target'
	}),
	thrown({
		id: EXTENSIONS_ERROR_IDS.CIRCUIT_OPEN, link: 'https://svti.me/ext-resilience',
		event: 'breaker.circuit-open', code: 'CIRCUIT_BROKEN', messagePrefix: 'circuit breaker is open - backend unavailable',
		cause: 'The optional breaker crossed its failure threshold and is protecting an unhealthy backend.',
		consequence: 'Awaited operations fail fast and fire-and-forget operations are skipped.',
		automaticRecovery: 'After resetTimeout, bounded probes test the backend and the first success closes the circuit.',
		nextAction: 'Restore the backend and inspect breaker state transitions before increasing thresholds.',
		sources: ['src/shared/breaker.js'], anchor: 'extensions-err-circuit-open'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.CAPABILITY_COOKIE_METRICS,
		event: 'capability-cookie.metrics-instrument.failed', component: 'runtime.capability-cookie', severity: 'error',
		problemPrefix: 'The capability-cookie metrics instrument threw; further instrument failures are not reported.',
		cause: 'The application-supplied metrics counter for capability-cookie misses threw when incremented.',
		consequence: 'Cookie validation continues unchanged. Every miss still calls the instrument, so the counter resumes if the fault clears, but later failures are silent on this instance.',
		automaticRecovery: 'None needed for validation; the instrument is called again on every miss.',
		nextAction: 'Fix the capability_cookie_misses_total counter of the registry passed as the metrics option; the error attribute carries what its inc() threw.',
		sources: ['src/capability-cookie.js'], anchor: 'extensions-err-capability-cookie-metrics'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.POSTGRES_POOL_IDLE_CLIENT,
		event: 'postgres.pool.idle-client.failed', component: 'runtime.postgres', severity: 'error',
		problemPrefix: 'An idle Postgres pool client reported an error.',
		cause: 'A pooled connection failed while idle: the server closed it, the network dropped, authentication expired, or TLS renegotiation failed.',
		consequence: 'That connection is discarded by the pool. In-flight queries on other connections are unaffected; the next checkout opens a fresh connection.',
		automaticRecovery: 'pg.Pool reconnects on demand and logs one info diagnostic once a connection works again, stating how long it was away; nothing is retried by this package.',
		nextAction: 'Read the error attribute (connection strings are redacted) and check Postgres logs, network stability, and idle timeouts between the instance and the database.',
		sources: ['src/postgres/index.js'], anchor: 'extensions-err-postgres-pool-idle-client'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.POSTGRES_POOL_METRICS,
		event: 'postgres.pool.metrics.failed', component: 'runtime.postgres', severity: 'error',
		problemPrefix: 'A metric of the Postgres client threw; further failures of this metric are not reported.',
		cause: 'A counter, gauge or histogram of the registry passed as the metrics option threw while it recorded a database operation. A common reason is a change to the label object it receives, which is frozen.',
		consequence: 'The database operation settles as usual, only the sample is missing. The metric is called again for every operation. Later failures of the same metric are silent on this client.',
		automaticRecovery: 'None needed for queries. Samples resume as soon as the metric stops throwing.',
		nextAction: 'Fix the metric named in the metric attribute; the error attribute carries what it threw. Copy a label object before you change it.',
		sources: ['src/postgres/_pool-operations.js'], anchor: 'extensions-err-postgres-pool-metrics'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.POSTGRES_TRANSACTION_CLIENT,
		event: 'postgres.transaction.client.failed', component: 'runtime.postgres', severity: 'error',
		problemPrefix: 'A Postgres connection checked out for a transaction reported an error.',
		cause: 'The server ended the connection, or the network dropped it, while a transaction held it: a failover or restart, idle_in_transaction_session_timeout, or pg_terminate_backend.',
		consequence: 'The statement in flight, or the next one, fails and the operation that ran the transaction rejects. The server rolls the transaction back unless the drop hit COMMIT, whose outcome is then unknown. The connection is discarded rather than returned to the pool. Reported once per connection.',
		automaticRecovery: 'pg.Pool opens a fresh connection on the next checkout. The failed operation is not retried by this package.',
		nextAction: 'The error attribute often says only that the connection terminated; the reason is in the Postgres log. Retry the failed operation if it is safe to, and after a drop during COMMIT check first whether it took effect.',
		sources: ['src/shared/pg-tx.js'], anchor: 'extensions-err-postgres-transaction-client'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.POSTGRES_MIGRATIONS_TRANSACTION_POOLER,
		event: 'postgres.migrations.transaction-pooler', component: 'runtime.postgres.migrations', severity: 'warn',
		problemPrefix: 'Postgres migrations are running over a connection that appears to use transaction pooling; session advisory locks and session timeouts are unsafe through a transaction pooler.',
		cause: 'migrate() or autoMigrate was called with a client whose connection settings indicate a transaction-pooling proxy (such as port 6432 or 6543, pgbouncer=true, a Supabase or Neon pooler host, or preparedStatements: false). The indicator attribute names the signal detected without exposing credentials or hostnames.',
		consequence: 'A transaction-pooling proxy can return the backend connection between statements, stranding the session advisory lock on one backend while DDL runs unlocked on another and causing later migrate() calls to fail with lock timeout 55P03.',
		automaticRecovery: 'None; this is a deployment topology issue. migrate() attempts an explicit pg_advisory_unlock before discarding the connection, but a transaction pooler can route that unlock to a different backend.',
		nextAction: 'Run migrate() once during deployment through a direct or session-pooled PostgreSQL connection, and set autoMigrate: false on runtime stores that connect through a transaction pooler.',
		sources: ['src/postgres/migrations.js'], anchor: 'extensions-err-postgres-migrations-transaction-pooler'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.POSTGRES_NOTIFY_PAYLOAD_NEAR_LIMIT,
		event: 'postgres.notify.payload-near-limit', component: 'runtime.postgres.notify', severity: 'warn',
		problemPrefix: 'A Postgres NOTIFY payload is approaching the 8000-byte transport limit.',
		cause: 'A notification longer than 7500 bytes arrived on the bridged channel; Postgres rejects payloads above roughly 8000 bytes at pg_notify time.',
		consequence: 'This notification is still processed. A slightly larger one makes pg_notify raise "payload string too long", which aborts the transaction that sent it: with a notify trigger, the application\'s own INSERT or UPDATE fails, and nothing reaches the bridge.',
		automaticRecovery: 'None; the limit is a server constant.',
		nextAction: 'Shrink the notified row (send an id and let clients fetch) or split the event; see the shortlink.',
		link: 'https://svti.me/pg-notify-limit',
		sources: ['src/postgres/notify.js'], anchor: 'extensions-err-postgres-notify-payload-near-limit'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.POSTGRES_NOTIFY_PARSE,
		event: 'postgres.notify.parse.failed', component: 'runtime.postgres.notify', severity: 'warn',
		problemPrefix: 'The application-owned Postgres NOTIFY parser, or the publish of its result, threw.',
		cause: 'The custom parse() passed to createNotifyBridge threw for this payload, or publishing the result it returned threw. For a parse() failure the error attribute carries only the name and code, since the message can quote the payload; a publish failure carries its message.',
		consequence: 'The notification is dropped and counted in notify_parse_errors_total; delivery of later notifications continues.',
		automaticRecovery: 'None for the dropped notification.',
		nextAction: 'Make parse() return null for payloads it cannot handle instead of throwing, and fix the producer that emits the unexpected shape.',
		sources: ['src/postgres/notify.js'], anchor: 'extensions-err-postgres-notify-parse'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.POSTGRES_TASKS_OUTCOME,
		event: 'postgres.tasks.outcome.failed', component: 'runtime.postgres.tasks', severity: 'error',
		problemPrefix: 'Postgres could not confirm a task outcome.',
		cause: 'The outcome write threw or left the same fence running. The report includes the SQLSTATE when available and sets suppressed for a skipped update.',
		consequence: 'The handler may already have completed its work. A row still running after fence expiry can run again.',
		automaticRecovery: 'Recovery can reclaim the row. A successful outcome write for this task name enables the next report.',
		nextAction: 'Check the SQLSTATE, update triggers, row policies and durable task status before repeating any external effect.',
		sources: ['src/postgres/tasks.js'], anchor: 'extensions-err-postgres-tasks-outcome'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.POSTGRES_TASKS_RESULT_CACHE,
		event: 'postgres.tasks.result-cache.failed', component: 'runtime.postgres.tasks', severity: 'warn',
		problemPrefix: 'The task committed but result caching did not finish.',
		cause: 'The cache rejected the result, the write outcome is unknown or the runner could not release the receipt.',
		consequence: 'The caller receives the committed result. An unconfirmed publication blocks cache misses. Failed cleanup on a shared pool can leave the result available after cache invalidation.',
		automaticRecovery: 'A confirmed rejection allows recovery from the receipt. An unresolved publication blocks retries on a miss until rowTtl expires or the task is erased.',
		nextAction: 'Check the cache size limit, lease duration and database permissions for receipt cleanup. Keep external effects idempotent.',
		sources: ['src/postgres/tasks.js'], anchor: 'extensions-err-postgres-tasks-result-cache'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.POSTGRES_TASKS_STATE_LISTENER,
		event: 'postgres.tasks.state-listener.failed', component: 'runtime.postgres.tasks', severity: 'warn',
		problemPrefix: 'The task state-change listener failed; task execution continues.',
		cause: 'The onStateChange callback threw synchronously or returned a promise that rejected.',
		consequence: 'The state transition itself was already committed; only the observer missed it. Later transitions still invoke the listener.',
		automaticRecovery: 'None; the listener is invoked again on the next transition.',
		nextAction: 'Fix the listener; it must not throw, and it should catch its own asynchronous failures.',
		sources: ['src/postgres/tasks.js'], anchor: 'extensions-err-postgres-tasks-state-listener'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.FORGET_JOB_EVICTED,
		event: 'forget.job-evicted', component: 'runtime.forget-jobs', severity: 'error',
		problemPrefix: 'The erasure job store dropped an exhausted job to record a new erasure.',
		cause: 'The durable job collection reached its capacity and exhausted work was eligible for eviction after terminal records.',
		consequence: 'That exhausted job can no longer be resumed from this collection. The new intent remains durable.',
		automaticRecovery: 'None for the removed job; pending and failed work is retained.',
		nextAction: 'Reconcile the opaque job reference with the erasure request log, finish any remaining erasure work and increase capacity or resolve exhausted jobs before they accumulate.',
		sources: ['src/redis/forget-jobs.js', 'src/postgres/forget-jobs.js'], anchor: 'extensions-err-forget-job-evicted'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.FORGET_JOB_MAINTENANCE,
		event: 'forget.job-maintenance-failed', component: 'runtime.forget-jobs', severity: 'error',
		problemPrefix: 'Erasure job metadata maintenance failed.',
		cause: 'The backend operation that prunes expired terminal job metadata failed.',
		consequence: 'Expired terminal metadata can remain physically stored. Reads still apply logical retention and active erasure work remains available.',
		automaticRecovery: 'The next operation or periodic maintenance pass retries bounded pruning while the store is open.',
		nextAction: 'Check backend connectivity, grants, script permissions and lock contention. Restore access and confirm maintenance succeeds before relying on the physical collection bound.',
		sources: ['src/redis/forget-jobs.js', 'src/postgres/forget-jobs.js'], anchor: 'extensions-err-forget-job-maintenance'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.CLOCK_SKEW_SAMPLE,
		event: 'redis.clock-skew.sample.failed', component: 'runtime.redis.clock-skew', severity: 'error',
		problemPrefix: 'A Redis clock-skew sample failed; the last good gauge value remains active.',
		cause: 'The TIME round trip to Redis threw, typically because the connection is down or the breaker is open.',
		consequence: 'The skew gauge keeps its previous value instead of reporting zero, and no trip callback fires from this round.',
		automaticRecovery: 'The next scheduled sample retries; the Redis client owns reconnection.',
		nextAction: 'Check Redis connectivity; if samples keep failing, the skew alert is blind and the clock should not be trusted for fencing decisions.',
		sources: ['src/redis/clock-skew.js'], anchor: 'extensions-err-clock-skew-sample'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.CLOCK_SAMPLE,
		event: 'redis.clock.sample.failed', component: 'runtime.redis.clock', severity: 'error',
		problemPrefix: 'A Redis cluster-clock sample failed; the last good state remains active.',
		cause: 'The TIME round trip to Redis threw, typically because the connection is down or the breaker is open.',
		consequence: 'The clock keeps its previous offset and skew instead of fabricating zero; disagreement checks skip this round.',
		automaticRecovery: 'The next scheduled sample retries; the Redis client owns reconnection.',
		nextAction: 'Check Redis connectivity; repeated failures mean the cluster clock is running on a stale offset.',
		sources: ['src/redis/clock.js'], anchor: 'extensions-err-clock-sample'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.CLOCK_NTP_SAMPLE,
		event: 'redis.clock.ntp-sample.failed', component: 'runtime.redis.clock', severity: 'warn',
		problemPrefix: 'The auxiliary NTP clock sample failed and was excluded from this round.',
		cause: 'The configured ntp() source threw or rejected.',
		consequence: 'This round votes with the local and Redis sources only; a stale NTP offset never keeps voting.',
		automaticRecovery: 'The next scheduled sample calls ntp() again.',
		nextAction: 'Check the NTP source the ntp option calls; the cluster clock stays healthy without it, but the third vote is missing.',
		sources: ['src/redis/clock.js'], anchor: 'extensions-err-clock-ntp-sample'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.CLOCK_LEADER_OFFSET,
		event: 'redis.clock.leader-offset-read.failed', component: 'runtime.redis.clock', severity: 'warn',
		problemPrefix: 'The cluster-clock leader offset could not be published or read; the prior state remains active.',
		cause: 'On the leader, writing its offset key to Redis threw. On a follower, reading the key threw or its value did not parse.',
		consequence: 'A failing leader leaves followers on the last offset it published until the key expires. A failing follower keeps using the last offset it read for at most leaderTtlMs after that read, then stamps from its own consistent() clock until a read succeeds.',
		automaticRecovery: 'The next scheduled sample publishes or reads the key again.',
		nextAction: 'Check Redis connectivity and confirm the leader instance is alive and publishing.',
		sources: ['src/redis/clock.js'], anchor: 'extensions-err-clock-leader-offset'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.CLOCK_LEADER_PROMISE,
		event: 'redis.clock.leader-promise.refused', component: 'runtime.redis.clock', severity: 'error',
		problemPrefix: 'The isLeader() of the cluster-clock leader option returned a Promise, which counts as no.',
		cause: 'isLeader() is asynchronous. The clock needs the answer at once, for every stamp().',
		consequence: 'This instance never publishes the leader offset. While no instance does, stamp() uses consistent() everywhere. Reported once per clock.',
		automaticRecovery: 'None.',
		nextAction: 'Pass a leader whose isLeader() returns true or false at once, such as the one of createLeader().',
		sources: ['src/redis/clock.js'], anchor: 'extensions-err-clock-leader-promise'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.BREAKER_CALLBACK,
		event: 'breaker.callback.failed', component: 'runtime.breaker', severity: 'error',
		problemPrefix: 'A method of a custom circuit breaker returned a Promise that rejected.',
		cause: 'An async success(), failure() or guard() of the breaker passed to a store or to withBreaker() failed. Nobody waits for these methods.',
		consequence: 'What the method did not finish stays undone. The operation itself keeps its result. Reported once until a promise of this breaker resolves again.',
		automaticRecovery: 'None for this call; the next operation calls the breaker as usual.',
		nextAction: 'Read the error and handle the failure inside the breaker method.',
		sources: ['src/shared/breaker-containment.js'], anchor: 'extensions-err-breaker-callback'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.CURSOR_INPUT_DROPPED,
		event: 'redis.cursor.input-dropped', component: 'runtime.redis.cursor', severity: 'warn',
		problemPrefix: 'Cursor input or background work was dropped; inspect the reason and stage counters.',
		cause: 'Invalid stored or relayed input, a refused operation, or failed background delivery. The finite reason and stage attributes identify the path without carrying payloads, identities, or backend error text.',
		consequence: 'The caller may see an incomplete result or peers may miss an update. Each instance reports once per reason/stage pair; cursor_input_dropped_total counts every observation or failed operation, including repeated reads of the same bad data.',
		automaticRecovery: 'Later valid input and successful operations proceed normally. Corrupt stored data is skipped and is not repaired by this diagnostic.',
		nextAction: 'Inspect cursor_input_dropped_total by reason and stage. Check writer compatibility for corruption and backend connectivity for failed operations. Use the existing operational event sink to collect these records.',
		sources: ['src/redis/cursor.js', 'src/shared/input-drops.js'], anchor: 'extensions-err-cursor-input-dropped'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.REDIS_REPLAY_INPUT_DROPPED,
		event: 'redis.replay.input-dropped', component: 'runtime.redis.replay', severity: 'warn',
		problemPrefix: 'Replay input or background work was dropped; inspect the reason and stage counters.',
		cause: 'Invalid stored or relayed input, a refused operation, or failed background delivery. The finite reason and stage attributes identify the path without carrying payloads, identities, or backend error text.',
		consequence: 'The caller may see an incomplete result or peers may miss an update. Each instance reports once per reason/stage pair; replay_input_dropped_total counts every observation or failed operation, including repeated reads of the same bad data.',
		automaticRecovery: 'Later valid input and successful operations proceed normally. Corrupt stored data is skipped and is not repaired by this diagnostic.',
		nextAction: 'Inspect replay_input_dropped_total by reason and stage. Check writer compatibility for corruption and backend connectivity for failed operations. Use the existing operational event sink to collect these records.',
		sources: ['src/redis/replay.js', 'src/redis/replay-migrate.js', 'src/shared/input-drops.js'], anchor: 'extensions-err-redis-replay-input-dropped'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.REDIS_REPLAY_STREAM_INPUT_DROPPED,
		event: 'redis.replay-stream.input-dropped', component: 'runtime.redis.replay-stream', severity: 'warn',
		problemPrefix: 'Stream replay input or background work was dropped; inspect the reason and stage counters.',
		cause: 'Invalid stored or relayed input, a refused operation, or failed background delivery. The finite reason and stage attributes identify the path without carrying payloads, identities, or backend error text.',
		consequence: 'The caller may see an incomplete result or peers may miss an update. Each instance reports once per reason/stage pair; replay_input_dropped_total counts every observation or failed operation, including repeated reads of the same bad data.',
		automaticRecovery: 'Later valid input and successful operations proceed normally. Corrupt stored data is skipped and is not repaired by this diagnostic.',
		nextAction: 'Inspect replay_input_dropped_total by reason and stage. Check writer compatibility for corruption and backend connectivity for failed operations. Use the existing operational event sink to collect these records.',
		sources: ['src/redis/replay-stream.js', 'src/shared/input-drops.js'], anchor: 'extensions-err-redis-replay-stream-input-dropped'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.CURSOR_SUBSCRIBER,
		event: 'redis.cursor.subscriber.failed', component: 'runtime.redis.cursor', severity: 'error',
		problemPrefix: 'The Redis cursor subscriber connection reported an error.',
		cause: 'The dedicated pub/sub connection that receives remote cursor updates emitted an error.',
		consequence: 'Remote cursor positions may be delayed or missed on this instance while the subscriber is unhealthy.',
		automaticRecovery: REDIS_RECONNECTS,
		nextAction: 'Inspect the Redis error and verify cursor propagation after reconnection.',
		sources: ['src/redis/cursor/redis-io.js'], anchor: 'extensions-err-cursor-subscriber'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.CURSOR_CLEANUP,
		event: 'redis.cursor.cleanup.failed', component: 'runtime.redis.cursor', severity: 'warn',
		problemPrefix: 'Cursor stale-entry cleanup failed; the next sweep retries.',
		cause: 'The cleanup Lua script threw for at least one active topic in a sweep. The failed attribute counts those topics out of the topics attribute, and the error attribute is the first failure.',
		consequence: 'Stale cursor entries on the failed topics linger until a later sweep succeeds; live updates are unaffected. Reported once per failure streak, and once more if the streak narrows from every topic failing to only some; a sweep with no failure re-arms it.',
		automaticRecovery: 'The periodic sweep runs the script again on every active topic.',
		nextAction: 'Check Redis health; failed equal to topics usually means Redis is unreachable. Topics are not logged, since they can carry user ids; if only some topics keep failing, scan the cursor hashes for one with a corrupt entry.',
		sources: ['src/redis/cursor/redis-io.js'], anchor: 'extensions-err-cursor-cleanup'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.CURSOR_FLUSH,
		event: 'redis.cursor.flush.failed', component: 'runtime.redis.cursor', severity: 'warn',
		problemPrefix: 'A cursor tick could not publish one or more topics; the other topics were flushed.',
		cause: 'Publishing a topic\'s coalesced cursor frame threw during a tick. The failed attribute counts those topics out of the flushed attribute, and the error attribute is the first failure.',
		consequence: 'Viewers on the failed topics miss those positions; the next move on such a topic is tried again on a later tick. Reported once per failure streak; a streak ends after ten seconds with no failed flush.',
		automaticRecovery: 'Every later tick publishes again.',
		nextAction: 'Read the error. A platform that refuses the publish itself fails every topic; a failure on only some topics points at their cursor data. Topics are not logged, since they can carry user ids.',
		sources: ['src/redis/cursor/scheduler.js'], anchor: 'extensions-err-cursor-flush'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.GROUPS_JOIN_HOOK,
		event: 'redis.groups.join-hook.failed', component: 'runtime.redis.groups', severity: 'error',
		problemPrefix: 'A Redis group onJoin hook returned a Promise that later rejected.',
		cause: 'onJoin is a synchronous admission hook. Returning a Promise refuses the join immediately; this event reports a later rejection from that Promise.',
		consequence: 'The join was refused before subscriber creation, roster writes or event publication.',
		automaticRecovery: 'A later join calls the hook again; no membership from the refused call is retained.',
		nextAction: 'Return false, a valid role or undefined synchronously. Perform asynchronous authorization before calling join().',
		sources: ['src/redis/groups.js'], anchor: 'extensions-err-groups-join-hook'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.GROUPS_EVENT_HOOK,
		event: 'redis.groups.event-hook.failed', component: 'runtime.redis.groups', severity: 'error',
		problemPrefix: 'A Redis group onLeave, onFull or onClose hook returned a Promise that rejected.',
		cause: 'An async hook failed. The hook attribute names it. The group calls these hooks without waiting for them.',
		consequence: 'What the hook did not finish stays undone. Membership and events of the group are unaffected.',
		automaticRecovery: 'None for this call; the next leave, refusal or close calls the hook again.',
		nextAction: 'Read the error and handle the failure inside the hook.',
		sources: ['src/redis/groups.js'], anchor: 'extensions-err-groups-event-hook'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.GROUPS_META_INITIALIZE,
		event: 'redis.groups.meta-initialize.failed', component: 'runtime.redis.groups', severity: 'warn',
		problemPrefix: 'The initial Redis group metadata write failed.',
		cause: 'Writing the group meta hash at construction threw.',
		consequence: 'getMeta() on this instance returns the initial in-memory metadata until a later write succeeds; other instances do not see it yet.',
		automaticRecovery: 'The next getMeta() or setMeta() call retries the write.',
		nextAction: 'Check Redis connectivity; metadata converges once a write succeeds.',
		sources: ['src/redis/groups.js'], anchor: 'extensions-err-groups-meta-initialize'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.GROUPS_HEARTBEAT,
		event: 'redis.groups.heartbeat.failed', component: 'runtime.redis.groups', severity: 'warn',
		problemPrefix: 'A Redis group heartbeat pipeline failed.',
		cause: 'The periodic pipeline that refreshes member timestamps and key expiry was rejected, or Redis refused one of its commands (READONLY after a failover, OOM, NOPERM).',
		consequence: 'If heartbeats keep failing past the member TTL, other instances treat this instance\'s members as gone and the group keys may expire. Reported once per failure streak per group; a successful heartbeat re-arms it.',
		automaticRecovery: 'The next heartbeat tick retries; a single failure inside the TTL window has no visible effect.',
		nextAction: 'Check Redis connectivity; sustained failures on one instance mean its members are being evicted cluster-wide.',
		sources: ['src/redis/groups.js'], anchor: 'extensions-err-groups-heartbeat'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.GROUPS_SUBSCRIBER,
		event: 'redis.groups.subscriber.failed', component: 'runtime.redis.groups', severity: 'error',
		problemPrefix: 'The Redis group subscriber connection reported an error.',
		cause: 'The dedicated pub/sub connection that receives cross-instance group events emitted an error.',
		consequence: 'Cross-instance group events may be delayed or missed on this instance while the subscriber is unhealthy.',
		automaticRecovery: REDIS_RECONNECTS,
		nextAction: 'Inspect the Redis error and connection health, then verify group event delivery.',
		sources: ['src/redis/groups.js'], anchor: 'extensions-err-groups-subscriber'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.LEADER_TICK,
		event: 'redis.leader.tick.failed', component: 'runtime.redis.leader', severity: 'error',
		problemPrefix: 'A Redis leader election tick failed; leadership is fail-closed.',
		cause: 'Redis failed to acquire or renew the leader lease. Election continues even with an open circuit breaker.',
		consequence: 'A current leader steps down on the failed renewal being reported rather than assuming it still holds the lease; a candidate does not acquire. If the failure is local to this instance, another instance acquires the lease once it expires; if every instance fails, leader-gated work pauses until a tick succeeds.',
		automaticRecovery: 'The next tick retries; the Redis client owns reconnection.',
		nextAction: 'Check Redis connectivity. The operation attribute says whether the failing step was acquire or renew.',
		sources: ['src/redis/leader.js'], anchor: 'extensions-err-leader-tick'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.LEADER_READ_CURRENT,
		event: 'redis.leader.read-current.failed', component: 'runtime.redis.leader', severity: 'warn',
		problemPrefix: 'The current Redis leader could not be read.',
		cause: 'currentLeader() could not read the lease key.',
		consequence: 'The caller receives null for this call; election itself is unaffected.',
		automaticRecovery: 'None; the caller decides whether to retry.',
		nextAction: 'Check Redis connectivity if this repeats.',
		sources: ['src/redis/leader.js'], anchor: 'extensions-err-leader-read-current'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.LEADER_RELEASE,
		event: 'redis.leader.release.failed', component: 'runtime.redis.leader', severity: 'warn',
		problemPrefix: 'The Redis leader lease could not be released; it expires by TTL.',
		cause: 'The compare-and-delete release on stop() threw.',
		consequence: 'No other instance can become leader until the lease TTL elapses; the stopping instance already treats itself as a non-leader.',
		automaticRecovery: 'The lease expires on its own; no other instance can accidentally release someone else\'s lease.',
		nextAction: 'Nothing unless the failover delay is unacceptable; then check Redis connectivity during shutdown.',
		sources: ['src/redis/leader.js'], anchor: 'extensions-err-leader-release'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.LEADER_CLAIM,
		event: 'redis.leader.claim.failed', component: 'runtime.redis.leader', severity: 'warn',
		problemPrefix: 'The leader could not note in Redis that it starts a cron job.',
		cause: 'Redis refused the claim of a svelte-realtime cron job or did not answer it within 500 ms. A Redis user with restricted keys may lack leader:cron:* and leader:handover, which begin with the key of the lease.',
		consequence: 'The job ran all the same. If another server takes over within the same minute, it can run the job once more. With late=true the job came due while no server led, and it was left out. Reported once per failure streak; a claim that succeeds re-arms it.',
		automaticRecovery: 'The next job claims again.',
		nextAction: 'Check Redis connectivity and the key patterns of the Redis user.',
		sources: ['src/redis/leader.js'], anchor: 'extensions-err-leader-claim'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.PRESENCE_HEARTBEAT_PUBLISH,
		event: 'redis.presence.heartbeat.publish-failed', component: 'runtime.redis.presence', severity: 'warn',
		problemPrefix: 'A presence heartbeat could not be published for one or more topics; the TTL refresh and the other topics went ahead.',
		cause: 'Publishing a topic\'s heartbeat roster threw. The failed attribute counts those topics out of the topics attribute, and the error attribute is the first failure.',
		consequence: 'Clients on the failed topics get no heartbeat, so a client maxAge sweep can drop users who are still present; the Redis TTL refresh is unaffected. Reported once per failure streak; a heartbeat with no failure re-arms it.',
		automaticRecovery: 'Every heartbeat publishes again.',
		nextAction: 'Read the error. A platform that refuses the publish itself fails every topic; a failure on only some topics points at their roster data. Topics are not logged, since they can carry user ids.',
		sources: ['src/redis/presence.js'], anchor: 'extensions-err-presence-heartbeat-publish'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.PRESENCE_KEYSPACE_SUBSCRIBER,
		event: 'redis.presence.keyspace-subscriber.failed', component: 'runtime.redis.presence', severity: 'error',
		problemPrefix: 'A presence keyspace-notification subscriber connection reported an error.',
		cause: 'A per-master connection subscribed to key-deletion events, which the presence cleanup of expired topics listens on, emitted an error after its subscription stood. An error before that is reported as EXTENSIONS-ERR-PRESENCE-KEYSPACE-SUBSCRIBE instead.',
		consequence: 'Presence expiry deletions from that master may be missed until reconciliation repairs the subscriber set.',
		automaticRecovery: 'A sweep of the masters runs at once. These connections do not reconnect: one that ended is replaced by a new connection to its master. One that stops answering is closed and reported as EXTENSIONS-ERR-REDIS-SUBSCRIBER-SILENT, then replaced the same way.',
		nextAction: 'Inspect the Redis error and confirm reconciliation restores expired presence state.',
		sources: ['src/redis/presence/subscriber.js'], anchor: 'extensions-err-presence-keyspace-subscriber'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.PRESENCE_KEYSPACE_SUBSCRIBE,
		event: 'redis.presence.keyspace-subscribe.failed', component: 'runtime.redis.presence', severity: 'warn',
		problemPrefix: 'The presence keyspace cleanup could not subscribe to key-deletion events.',
		cause: 'psubscribe to __keyevent@*__:del failed: an ACL denied the user PSUBSCRIBE or that channel pattern (NOPERM), the connection failed or dropped during the call, in which case the error is the one the connection raised (a refused login, for example), or on a cluster the master did not answer within 10 seconds and the connection was closed. Redis accepts the subscription even when keyspace notifications are disabled, so a disabled notify-keyspace-events setting never produces this event; the subscription then succeeds and receives nothing, and EXTENSIONS-ERR-PRESENCE-KEYSPACE-EVENTS-OFF reports the setting where the server lets it be read.',
		consequence: 'This instance is not told when a topic\'s presence hash is deleted because the last instance presenting it stopped heartbeating, so its sync-only observers keep showing the last roster until new presence traffic or a reload.',
		automaticRecovery: 'On a cluster the master is subscribed again with a backoff from 1 to 30 seconds, sooner when the topology changes, and each kind of failure is reported once per streak per master. On standalone Redis the subscription is attempted again only when the presence subscriber connection is set up again.',
		nextAction: 'For NOPERM, grant the Redis user +psubscribe and the pattern &__keyevent@*__:del; otherwise check connectivity to the server (on a cluster, the master attribute names it). On a cluster the next retry subscribes again; on standalone Redis restart the instance. For the cleanup to receive anything once subscribed, notify-keyspace-events must include E and g (for example Eg) on every master; see the shortlink.',
		link: 'https://svti.me/redis-keyspace',
		sources: ['src/redis/presence/subscriber.js'], anchor: 'extensions-err-presence-keyspace-subscribe'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.PRESENCE_KEYSPACE_EVENTS_OFF,
		event: 'redis.presence.keyspace-events.off', component: 'runtime.redis.presence', severity: 'warn',
		problemPrefix: 'A Redis server\'s keyspace notification setting cannot deliver the key deletions the presence cleanup listens for.',
		cause: 'notify-keyspace-events on that server lacks E (keyevent notifications) or g (generic commands, also included in A); the flags attribute carries its value. Redis accepts the subscription regardless, so nothing else reports this.',
		consequence: 'The keyspace cleanup never fires for topics whose presence hash lives on that server: when the last instance presenting a topic dies, its sync-only observers keep showing the last roster until new presence traffic or a reload.',
		automaticRecovery: 'None; this is server configuration. The setting is read when the subscription is set up, so a corrected server is checked again the next time it is.',
		nextAction: 'Run CONFIG SET notify-keyspace-events Eg on every master (or add E and g to the flags it already has), and set it in redis.conf so a restart keeps it; see the shortlink.',
		link: 'https://svti.me/redis-keyspace',
		sources: ['src/redis/presence/subscriber.js'], anchor: 'extensions-err-presence-keyspace-events-off'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.PRESENCE_KEYSPACE_RECONCILE,
		event: 'redis.presence.keyspace-reconcile.failed', component: 'runtime.redis.presence', severity: 'error',
		problemPrefix: 'Presence keyspace subscriber reconciliation failed; it is retried with a backoff.',
		cause: 'Re-reading the cluster master set or re-subscribing a master threw, or a master\'s CLUSTER MYID failed or was not answered within 10 seconds.',
		consequence: 'Masters added by a failover may not have a keyspace subscriber yet, so expiry cleanup from them lags.',
		automaticRecovery: 'Reconciliation reruns after a backoff from 1 to 30 seconds, and at once on the next topology event or subscriber error; while sweeps keep failing, a node joining (+node) starts at most one sweep between two retries. A master ioredis dropped from its node list is swept again once a refreshed slot map lists it: when a sweep missed a master that did not answer, or one the last slot map listed that ioredis no longer does, its retry reads the slot map first. A failed sweep is reported once per failure streak, a master that does not answer once until it answers or the slot map drops it.',
		nextAction: 'Check cluster health; if it persists, inspect connectivity to individual masters, and that the Redis user may run CLUSTER MYID (+cluster|myid).',
		sources: ['src/redis/presence/subscriber.js'], anchor: 'extensions-err-presence-keyspace-reconcile'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.PRESENCE_SUBSCRIBER,
		event: 'redis.presence.subscriber.failed', component: 'runtime.redis.presence', severity: 'error',
		problemPrefix: 'The Redis presence subscriber connection reported an error.',
		cause: 'The dedicated pub/sub connection that receives cross-instance presence events emitted an error.',
		consequence: 'Cross-instance presence diffs may be delayed or missed on this instance while the subscriber is unhealthy.',
		automaticRecovery: REDIS_RECONNECTS,
		nextAction: 'Inspect Redis connectivity and verify presence diffs resume.',
		sources: ['src/redis/presence/subscriber.js'], anchor: 'extensions-err-presence-subscriber'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.PUBLISH_ON_COMMIT,
		event: 'redis.publish.on-commit.failed', component: 'runtime.redis.publish', severity: 'error',
		problemPrefix: 'An onCommit callback of a publish through a Redis bus returned a Promise that rejected.',
		cause: 'An async onCommit failed. Nobody waits for it.',
		consequence: 'What the callback did not finish stays undone. The publish itself was committed and relayed as usual.',
		automaticRecovery: 'None for this call; the next publish calls its callback as usual.',
		nextAction: 'Read the error and handle the failure inside onCommit.',
		sources: ['src/redis/_publish-receipts.js'], anchor: 'extensions-err-publish-on-commit'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.PUBLISH_RATE_SUBSCRIBER,
		event: 'redis.publish-rate.subscriber.failed', component: 'runtime.redis.publish-rate', severity: 'error',
		problemPrefix: 'The cluster publish-rate subscriber connection reported an error.',
		cause: 'The dedicated pub/sub connection that receives remote rate samples emitted an error.',
		consequence: 'Cluster-wide rate views go stale and admission decisions lose remote samples until the subscriber recovers.',
		automaticRecovery: 'The Redis client owns reconnection; stale remote samples age out.',
		nextAction: 'Inspect Redis connectivity and verify remote rate samples resume.',
		sources: ['src/redis/publish-rate.js'], anchor: 'extensions-err-publish-rate-subscriber'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.PUBLISH_RATE_LISTENER,
		event: 'redis.publish-rate.listener.failed', component: 'runtime.redis.publish-rate', severity: 'error',
		problemPrefix: 'A publish-rate threshold listener threw; aggregation continues.',
		cause: 'An onPublishRate callback threw, or returned a promise that rejected, while being told about crossings.',
		consequence: 'That listener missed this set of crossings; other listeners and the aggregation loop are unaffected.',
		automaticRecovery: 'None; the listener is invoked again on the next crossing.',
		nextAction: 'Handle the failure inside the listener.',
		sources: ['src/redis/publish-rate.js'], anchor: 'extensions-err-publish-rate-listener'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.RATELIMIT_PROXY_COLLAPSE,
		event: 'redis.ratelimit.proxy-collapse-risk', component: 'runtime.redis.ratelimit', severity: 'warn',
		problemPrefix: 'A private or loopback rate-limit key was denied while no trusted address header is configured.',
		cause: 'keyBy is ip (the default), no ADDRESS_HEADER is set, and a denied bucket key was a private or loopback address, which is what every client looks like behind an unconfigured reverse proxy.',
		consequence: 'All clients share one bucket: one busy client rate-limits everyone. Reported once per limiter; the address itself is never printed.',
		automaticRecovery: 'None; this is configuration.',
		nextAction: 'Configure ADDRESS_HEADER and XFF_DEPTH on the adapter so the real client address is resolved, or pass an explicit keyBy resolver.',
		sources: ['src/redis/ratelimit.js'], anchor: 'extensions-err-ratelimit-proxy-collapse'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.REGISTRY_SUBSCRIBER,
		event: 'redis.registry.subscriber.failed', component: 'runtime.redis.registry', severity: 'error',
		problemPrefix: 'The connection-registry subscriber connection reported an error.',
		cause: 'The dedicated pub/sub connection that receives cross-instance requests and replies emitted an error.',
		consequence: 'Cross-instance requests and replies may be delayed or lost while the subscriber is unhealthy; pending requests still time out normally.',
		automaticRecovery: 'The Redis client owns reconnection; pending requests remain bounded by timeout.',
		nextAction: 'Inspect Redis connectivity and verify cross-instance request/reply delivery.',
		sources: ['src/redis/registry.js'], anchor: 'extensions-err-registry-subscriber'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.SHARDED_SUBSCRIBER,
		event: 'redis.sharded-pubsub.subscriber.failed', component: 'runtime.redis.sharded-pubsub', severity: 'error',
		problemPrefix: 'A sharded pub/sub subscriber connection reported an error.',
		cause: 'A shard-channel subscriber emitted an error, commonly the server-initiated unsubscribe during a slot migration.',
		consequence: 'Delivery on the affected shard channels is interrupted until ownership is refreshed and the subscriptions are restored.',
		automaticRecovery: 'The bus marks the slot map stale, refreshes ownership, re-subscribes wanted channels, and logs one info diagnostic once they are back with how long the subscriber was away and whether clients were asked to reload.',
		nextAction: 'Inspect the Redis error and verify the topology refresh and shard delivery complete.',
		sources: ['src/redis/sharded-pubsub.js'], anchor: 'extensions-err-sharded-subscriber'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.SHARDED_SUBSCRIBER_ENDED,
		event: 'redis.sharded-pubsub.subscriber.ended', component: 'runtime.redis.sharded-pubsub', severity: 'error',
		problemPrefix: 'A sharded pub/sub subscriber connection ended for good.',
		cause: 'A connection that holds shard channels ended and will not reconnect. On a standalone server it is the bus\'s subscriber, whose retryStrategy gave up after a disconnect (CLIENT KILL, a server restart, a network failure) or which was closed. On a Redis Cluster it is the connection to one master, which never reconnects: the master dropped it, restarted, failed over or was removed, or the bus closed the connection because nothing arrived on it for 10 s after a PING or 5 s after a subscription was sent; the master attribute is that master\'s node id. On a cluster it is reported only for a connection that held channels.',
		consequence: 'Messages on the channels it held do not reach this instance until they are subscribed again; local publishes are unaffected. Reported once per failure streak.',
		automaticRecovery: 'On a standalone server the bus opens a fresh subscriber after 1 s, then with the delay doubling up to 30 s while one ends or channels are refused, and subscribes every channel it holds there in batches of up to 512, splitting a batch Redis refuses so the channels it accepts are held. Accepted channels keep delivering while refused channels are retried on the same connection; channels released meanwhile are not retried. On a Redis Cluster the reconciliation reads the slot map, opens a connection to each channel\'s owner and subscribes it there, retrying as EXTENSIONS-ERR-SHARDED-RECONCILE and EXTENSIONS-ERR-SHARDED-CHANNEL-RECONCILE describe. On a bus with a breaker, the clients on __realtime get a `recovered` event with `recovery: { refetch: true }` once the channels are held again. A restore that completes logs one info diagnostic stating how long the subscriber was away and that clients were asked to reload, and re-arms this report.',
		nextAction: 'Check Redis connectivity and, on a cluster, the health of the master the master attribute names. On a standalone server, give the client a retryStrategy that keeps reconnecting if the subscriber should not need replacing.',
		sources: ['src/redis/sharded-pubsub.js'], anchor: 'extensions-err-sharded-subscriber-ended'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.SHARDED_CHANNEL_RECONCILE,
		event: 'redis.sharded-pubsub.channel-reconcile.failed', component: 'runtime.redis.sharded-pubsub', severity: 'error',
		problemPrefix: 'A sharded pub/sub channel could not be re-subscribed on its new owner.',
		cause: 'SSUBSCRIBE on the channel\'s new slot owner threw or timed out after a reshard, the slot had no owner in the cluster\'s slot map, or the bus has no connection to its owner: ioredis does not list it as a master yet, which the bus has the slot map read again for, or a master did not give its id (CLUSTER MYID failed or took longer than 5 seconds), which the error then mentions. The channel is not logged, since it is built from a topic; the slot attribute identifies the first failed one and the failed attribute counts them.',
		consequence: 'Messages on those channels are missed on this instance until a retry re-subscribes them; the other moved channels were handled. Reported once per failure streak; a reconciliation that completes re-arms it.',
		automaticRecovery: 'Yes: the reconciliation is retried after 1 s, then with the delay doubling up to 30 s, until every moved channel is subscribed on its owner. A subscriber error retries at once.',
		nextAction: 'Check the health of the node that owns the slot attribute (CLUSTER SHARDS or CLUSTER SLOTS), and for NOPERM the Redis user\'s channel permissions. Delivery resumes on its own once the node accepts the subscription.',
		sources: ['src/redis/sharded-pubsub.js'], anchor: 'extensions-err-sharded-channel-reconcile'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.SHARDED_HEALTH_CHANNEL,
		event: 'redis.sharded-pubsub.health-channel.failed', component: 'runtime.redis.sharded-pubsub', severity: 'error',
		problemPrefix: 'A sharded pub/sub bus with a breaker could not subscribe the shard channel of its health topic.',
		cause: 'SSUBSCRIBE on the shard channel of __realtime (channelPrefix plus shardKey(\'__realtime\')) was refused or timed out, or on a cluster its slot had no reachable owner. The channel is not logged; the slot attribute identifies it.',
		consequence: 'Refetch requests from other instances do not reach this one, so its clients are not asked to reload after another instance dropped relays. Its own degraded and recovered events and its own requests to the other instances are unaffected. Reported once per failure streak.',
		automaticRecovery: 'Yes: the subscription is retried after 1 s, then with the delay doubling up to 30 s, while the bus is active.',
		nextAction: 'Allow the Redis user that channel (for example `&uws:sharded:__realtime` with the default prefix and shard key), and on a cluster check the health of the node that owns the slot attribute.',
		sources: ['src/redis/sharded-pubsub.js'], anchor: 'extensions-err-sharded-health-channel'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.SHARDED_RECONCILE,
		event: 'redis.sharded-pubsub.reconcile.failed', component: 'runtime.redis.sharded-pubsub', severity: 'error',
		problemPrefix: 'Sharded pub/sub reconciliation could not refresh slot ownership.',
		cause: 'Reading CLUSTER SLOTS threw or took longer than 5 seconds, or no master gave its id (CLUSTER MYID failed or took longer than 5 seconds on every one), while reconciling after a subscriber error, after a master\'s subscriber connection ended (one closed for not answering included), or on a retry.',
		consequence: 'Channels that moved during the reshard stay unsubscribed on this instance until a reconciliation succeeds. Reported once per failure streak; a reconciliation that completes re-arms it.',
		automaticRecovery: 'Yes: the reconciliation is retried after 1 s, then with the delay doubling up to 30 s, until it completes. A subscriber error retries at once.',
		nextAction: 'Check cluster health and run CLUSTER SLOTS from the instance, and check that the Redis user may run CLUSTER MYID (+cluster|myid); delivery resumes on its own once the slot map and the masters\' ids can be read.',
		sources: ['src/redis/sharded-pubsub.js'], anchor: 'extensions-err-sharded-reconcile'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.PUBSUB_ENVELOPE_OVERSIZED,
		event: 'redis.pubsub.envelope.oversized', component: 'runtime.redis.pubsub', severity: 'warn',
		problemPrefix: 'A publish envelope exceeds maxEnvelopeBytes and was not relayed.',
		cause: 'The serialized ordinary publish envelope exceeds the byte limit enforced by peers. Oversized publishBatched calls reject before delivery instead.',
		consequence: 'Local delivery is retained, but remote instances and sibling workers miss this envelope. Reported once per oversized streak.',
		automaticRecovery: 'The next envelope within the limit is relayed normally and re-arms the report.',
		nextAction: 'Reduce publish payload sizes, or raise maxEnvelopeBytes consistently on every instance.',
		sources: ['src/redis/pubsub.js', 'src/redis/sharded-pubsub.js'], anchor: 'extensions-err-pubsub-envelope-oversized'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.TOPIC_BROADCAST_ENVELOPE_OVERSIZED,
		event: 'redis.topic-broadcast.envelope.oversized', component: 'runtime.redis.topic-broadcast', severity: 'warn',
		problemPrefix: 'A topic broadcast reply exceeds maxEnvelopeBytes and was not relayed.',
		cause: 'The serialized reply envelope exceeds the byte limit enforced by peers.',
		consequence: 'The requesting instance cannot collect these replies and may wait until its timeout. Reported once per oversized streak.',
		automaticRecovery: 'The next envelope within the limit is relayed normally and re-arms the report.',
		nextAction: 'Reduce subscriber reply sizes, or raise maxEnvelopeBytes consistently on every instance.',
		sources: ['src/redis/topic-broadcast.js'], anchor: 'extensions-err-topic-broadcast-envelope-oversized'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.PUBSUB_TRACE_OMITTED,
		event: 'redis.pubsub.trace-context.omitted', component: 'runtime.redis.pubsub', severity: 'warn',
		problemPrefix: 'Trace context was omitted from a relay envelope that would otherwise exceed maxEnvelopeBytes.',
		cause: 'The application payload alone fits under maxEnvelopeBytes, but adding the traceparent and tracestate fields would push the envelope over it, and receiving instances drop oversized envelopes before parsing.',
		consequence: 'The message is relayed and delivered without tracing fields; the consumer operation on other instances starts a new trace instead of continuing this one. Reported once per bus.',
		automaticRecovery: 'None; each affected envelope is relayed untraced.',
		nextAction: 'Raise maxEnvelopeBytes on every instance of the bus, or shrink payloads that sit within a few hundred bytes of the cap.',
		sources: ['src/redis/pubsub.js'], anchor: 'extensions-err-pubsub-trace-omitted'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.SHARDED_TRACE_OMITTED,
		event: 'redis.sharded-pubsub.trace-context.omitted', component: 'runtime.redis.sharded-pubsub', severity: 'warn',
		problemPrefix: 'Trace context was omitted from a shard relay envelope that would otherwise exceed maxEnvelopeBytes.',
		cause: 'The application payload alone fits under maxEnvelopeBytes, but adding the traceparent and tracestate fields would push the envelope over it, and receiving instances drop oversized envelopes before parsing.',
		consequence: 'The message is relayed and delivered without tracing fields; the consumer operation on other instances starts a new trace instead of continuing this one. Reported once per bus.',
		automaticRecovery: 'None; each affected envelope is relayed untraced.',
		nextAction: 'Raise maxEnvelopeBytes on every instance of the bus, or shrink payloads that sit within a few hundred bytes of the cap.',
		sources: ['src/redis/sharded-pubsub.js'], anchor: 'extensions-err-sharded-trace-omitted'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.REDIS_REPLAY_STORAGE_FALLBACK,
		event: 'redis.replay.storage-fallback', component: 'runtime.redis.replay', severity: 'warn',
		problemPrefix: 'Replay storage failed. Attempting live delivery without a replay sequence.',
		cause: 'Redis replay confirmed a refusal before append and the buffer was created with localFanoutOnStorageFailure.',
		consequence: 'Live delivery may reach current subscribers. Reconnecting clients cannot rely on replaying this message. Only the first fallback is reported. replay_storage_fallbacks_total counts every attempt.',
		automaticRecovery: 'Yes for later publishes: each one tries the store first and is stored again once Redis answers. Messages that fell back are not backfilled.',
		nextAction: 'Check Redis connectivity and the breaker, then read replay_storage_fallbacks_total for how many publishes went unstored. The requestId attribute correlates the first one with its request.',
		sources: ['src/redis/replay.js'], anchor: 'extensions-err-redis-replay-storage-fallback'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.REDIS_REPLAY_STREAM_STORAGE_FALLBACK,
		event: 'redis.replay-stream.storage-fallback', component: 'runtime.redis.replay-stream', severity: 'warn',
		problemPrefix: 'Stream replay storage failed. Attempting live delivery without a replay sequence.',
		cause: 'Redis replay confirmed a refusal before append and the buffer was created with localFanoutOnStorageFailure.',
		consequence: 'Live delivery may reach current subscribers. Reconnecting clients cannot rely on replaying this message. Only the first fallback is reported. replay_storage_fallbacks_total counts every attempt.',
		automaticRecovery: 'Yes for later publishes: each one tries the store first and is stored again once Redis answers. Messages that fell back are not backfilled.',
		nextAction: 'Check Redis connectivity and the breaker, then read replay_storage_fallbacks_total for how many publishes went unstored. The requestId attribute correlates the first one with its request.',
		sources: ['src/redis/replay-stream.js'], anchor: 'extensions-err-redis-replay-stream-storage-fallback'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.POSTGRES_REPLAY_STORAGE_FALLBACK,
		event: 'postgres.replay.storage-fallback', component: 'runtime.postgres.replay', severity: 'warn',
		problemPrefix: 'Replay storage failed. Attempting live delivery without a replay sequence.',
		cause: 'Postgres replay confirmed a refusal before commit and the buffer was created with localFanoutOnStorageFailure.',
		consequence: 'Live delivery may reach current subscribers. Reconnecting clients cannot rely on replaying this message. Only the first fallback is reported. replay_storage_fallbacks_total counts every attempt.',
		automaticRecovery: 'Yes for later publishes: each one tries the store first and is stored again once Postgres answers. Messages that fell back are not backfilled.',
		nextAction: 'Check Postgres connectivity and the breaker, then read replay_storage_fallbacks_total for how many publishes went unstored. The requestId attribute correlates the first one with its request.',
		sources: ['src/postgres/replay.js'], anchor: 'extensions-err-postgres-replay-storage-fallback'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.REDIS_REPLAY_RETENTION_UNBOUNDED,
		event: 'redis.replay.retention-unbounded', component: 'runtime.redis.replay', severity: 'warn',
		problemPrefix: 'A Redis replay buffer was created with no ttlSeconds and no forgetUserId, so its stored payloads never expire and live.forget cannot erase them.',
		cause: 'The Redis replay buffer options leave ttlSeconds at 0 (no expiry) and set no forgetUserId extractor. Both are opt-in because the store cannot know how long the application must keep its payloads or whose payload a record is.',
		consequence: 'Records stay in Redis until the size bound evicts them, and purgeUser removes none of them, so a user erasure leaves the payloads of that user in place. Reported once per process for this store kind.',
		automaticRecovery: 'None; this is configuration.',
		nextAction: 'Set ttlSeconds to the longest time a record must be kept, set forgetUserId to map a record to the user it belongs to, or both.',
		sources: ['src/redis/replay.js'], anchor: 'extensions-err-redis-replay-retention-unbounded'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.REDIS_REPLAY_STREAM_RETENTION_UNBOUNDED,
		event: 'redis.replay-stream.retention-unbounded', component: 'runtime.redis.replay-stream', severity: 'warn',
		problemPrefix: 'A Redis stream replay buffer was created with no ttlSeconds and no forgetUserId, so its stored payloads never expire and live.forget cannot erase them.',
		cause: 'The Redis stream replay buffer options leave ttlSeconds at 0 (no expiry) and set no forgetUserId extractor. Both are opt-in because the store cannot know how long the application must keep its payloads or whose payload a record is.',
		consequence: 'Records stay in Redis until the size bound evicts them, and purgeUser removes none of them, so a user erasure leaves the payloads of that user in place. Reported once per process for this store kind.',
		automaticRecovery: 'None; this is configuration.',
		nextAction: 'Set ttlSeconds to the longest time a record must be kept, set forgetUserId to map a record to the user it belongs to, or both.',
		sources: ['src/redis/replay-stream.js'], anchor: 'extensions-err-redis-replay-stream-retention-unbounded'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.POSTGRES_REPLAY_RETENTION_UNBOUNDED,
		event: 'postgres.replay.retention-unbounded', component: 'runtime.postgres.replay', severity: 'warn',
		problemPrefix: 'A Postgres replay buffer was created with no ttlSeconds and no forgetUserId, so its stored payloads never expire and live.forget cannot erase them.',
		cause: 'The Postgres replay buffer options leave ttlSeconds at 0 (no expiry) and set no forgetUserId extractor. Both are opt-in because the store cannot know how long the application must keep its payloads or whose payload a record is.',
		consequence: 'Records stay in Postgres until the size bound evicts them, and purgeUser removes none of them, so a user erasure leaves the payloads of that user in place. Reported once per process for this store kind.',
		automaticRecovery: 'None; this is configuration.',
		nextAction: 'Set ttlSeconds to the longest time a record must be kept, set forgetUserId to map a record to the user it belongs to, or both.',
		sources: ['src/postgres/replay.js'], anchor: 'extensions-err-postgres-replay-retention-unbounded'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.REDIS_REPLAY_TOPICS_OVER_CAP,
		event: 'redis.replay.topics-over-cap', component: 'runtime.redis.replay', severity: 'warn',
		problemPrefix: 'The Redis replay store holds more topics than maxTopics, so the least recently used ones are being evicted with their history.',
		cause: 'The one-time scan of the replay keys found more existing topics than the maxTopics option allows. The topics attribute is the number found and maxTopics the configured cap; the cap covers every instance sharing the key prefix.',
		consequence: 'Each topic created from now on evicts the least recently used topic past the cap: its events are deleted, and a client that missed one loads the full data. Reported once per process.',
		automaticRecovery: 'None; this is configuration.',
		nextAction: 'Set maxTopics to at least the number of topics the deployment keeps replay history for, on every instance. replay_topic_evictions_total shows the eviction rate.',
		sources: ['src/redis/replay.js', 'src/redis/replay-stream.js'], anchor: 'extensions-err-redis-replay-topics-over-cap'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.REDIS_REPLAY_DROPPED_TOPICS_IN_USE,
		event: 'redis.replay.dropped-topics-in-use', component: 'runtime.redis.replay', severity: 'warn',
		problemPrefix: 'Topics that the Redis replay store dropped past maxTopics keep getting events.',
		cause: 'More topics are in use than maxTopics allows. The store drops the one idle longest whenever another gets an event, and the dropped ones get events again: as many as maxTopics, but at least 10 and at most 100, within an hour in this process. The maxTopics attribute is the configured cap, which covers every instance sharing the store.',
		consequence: 'A dropped topic has lost its events, so a client that missed one loads the full data instead of a replay. Live delivery goes on under the same numbers. Reported once per process.',
		automaticRecovery: 'None; this is configuration.',
		nextAction: 'Set maxTopics above the number of topics in use at the same time, on every instance. replay_topic_evictions_total shows how often topics are dropped.',
		sources: ['src/redis/_replay-topics.js'], anchor: 'extensions-err-redis-replay-dropped-topics-in-use'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.POSTGRES_REPLAY_TOPICS_OVER_CAP,
		event: 'postgres.replay.topics-over-cap', component: 'runtime.postgres.replay', severity: 'warn',
		problemPrefix: 'The Postgres replay table holds more topics than maxTopics, so the least recently used ones are being evicted with their history.',
		cause: 'The first topic count after the store became ready found more sequence rows than the maxTopics option allows. The topics attribute is the number found and maxTopics the configured cap; the cap covers every instance sharing the table.',
		consequence: 'The bounded cleanup and each topic creation evict the least recently used topics past the cap: their events are deleted, and a client that missed one loads the full data. Reported once per process.',
		automaticRecovery: 'None; this is configuration.',
		nextAction: 'Set maxTopics to at least the number of topics the deployment keeps replay history for, on every instance. replay_topic_evictions_total shows the eviction rate.',
		sources: ['src/postgres/replay.js'], anchor: 'extensions-err-postgres-replay-topics-over-cap'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.POSTGRES_REPLAY_DROPPED_TOPICS_IN_USE,
		event: 'postgres.replay.dropped-topics-in-use', component: 'runtime.postgres.replay', severity: 'warn',
		problemPrefix: 'Topics that the Postgres replay store dropped past maxTopics keep getting events.',
		cause: 'More topics are in use than maxTopics allows. The store drops the one idle longest whenever another gets an event, and the dropped ones get events again: as many as maxTopics, but at least 10 and at most 100, within an hour in this process. The maxTopics attribute is the configured cap, which covers every instance sharing the store.',
		consequence: 'A dropped topic has lost its events, so a client that missed one loads the full data instead of a replay. Live delivery goes on under the same numbers. Reported once per process.',
		automaticRecovery: 'None; this is configuration.',
		nextAction: 'Set maxTopics above the number of topics in use at the same time, on every instance. replay_topic_evictions_total shows how often topics are dropped.',
		sources: ['src/postgres/replay.js'], anchor: 'extensions-err-postgres-replay-dropped-topics-in-use'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.REPLAY_LOST_TOPICS_OVER_CAP,
		event: 'replay.lost-topics-over-cap', component: 'runtime.replay', severity: 'error',
		problemPrefix: 'A replay store lost events on more topics than it can remember, so the pages of the others are not told to load again.',
		cause: 'Redis or PostgreSQL refused events of more topics than the store remembers at a time: 8192, or maxTopics if that is higher. The topics attribute is the limit.',
		consequence: 'Pages of the topics past the limit, and clients that return to them, can keep old rows until the next change. Reported once per process.',
		automaticRecovery: 'The remembered topics get a new epoch and a gap notice once the store accepts writes again. The others do not.',
		nextAction: 'Find out why the store refuses writes. Once it accepts them again, publish `__realtime.gap` on the topics that matter, or restart the server so that pages connect again. Set maxTopics to the number of topics in use.',
		sources: ['src/shared/replay-loss.js'], anchor: 'extensions-err-replay-lost-topics-over-cap'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.REDIS_DEAD_LETTER_RETENTION_UNBOUNDED,
		event: 'redis.dead-letter.retention-unbounded', component: 'runtime.redis.dead-letter', severity: 'warn',
		problemPrefix: 'A Redis dead-letter store was created with no ttlMs and no forgetUserId, so its stored payloads never expire and live.forget cannot erase them.',
		cause: 'The Redis dead-letter store options leave ttlMs at 0 (no expiry) and set no forgetUserId extractor. Both are opt-in because the store cannot know how long the application must keep its payloads or whose payload a record is.',
		consequence: 'Records stay in Redis until the size bound evicts them, and purgeUser removes none of them, so a user erasure leaves the payloads of that user in place. Reported once per process for this store kind.',
		automaticRecovery: 'None; this is configuration.',
		nextAction: 'Set ttlMs to the longest time a record must be kept, set forgetUserId to map a record to the user it belongs to, or both.',
		sources: ['src/redis/dead-letter.js'], anchor: 'extensions-err-redis-dead-letter-retention-unbounded'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.POSTGRES_DEAD_LETTER_RETENTION_UNBOUNDED,
		event: 'postgres.dead-letter.retention-unbounded', component: 'runtime.postgres.dead-letter', severity: 'warn',
		problemPrefix: 'A Postgres dead-letter store was created with no ttlMs and no forgetUserId, so its stored payloads never expire and live.forget cannot erase them.',
		cause: 'The Postgres dead-letter store options leave ttlMs at 0 (no expiry) and set no forgetUserId extractor. Both are opt-in because the store cannot know how long the application must keep its payloads or whose payload a record is.',
		consequence: 'Records stay in Postgres until the size bound evicts them, and purgeUser removes none of them, so a user erasure leaves the payloads of that user in place. Reported once per process for this store kind.',
		automaticRecovery: 'None; this is configuration.',
		nextAction: 'Set ttlMs to the longest time a record must be kept, set forgetUserId to map a record to the user it belongs to, or both.',
		sources: ['src/postgres/dead-letter.js'], anchor: 'extensions-err-postgres-dead-letter-retention-unbounded'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.RATELIMIT_STORE_FLOOR,
		event: 'redis.ratelimit.store-unreachable', component: 'runtime.redis.ratelimit', severity: 'warn',
		problemPrefix: 'The rate-limit store is unreachable; verdicts are decided on the in-process floor.',
		cause: 'A rate-limit decision could not reach Redis, and the limiter was created with an in-process floor, so this instance decided on its own.',
		consequence: 'Limits hold per instance while degraded: with N instances a client can be allowed up to N times the floor budget. Reported once per limiter; ratelimit_storage_fallbacks_total counts every local verdict.',
		automaticRecovery: 'Yes: every decision tries Redis first, so cluster-wide limiting resumes as soon as the store answers.',
		nextAction: 'Check Redis connectivity and the breaker. If per-instance limits are not acceptable for this route, create the limiter without a floor so an unreachable store fails the call instead.',
		sources: ['src/redis/ratelimit.js'], anchor: 'extensions-err-ratelimit-store-floor'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.COMPOSITE_RATELIMIT_STORE_FLOOR,
		event: 'redis.composite-ratelimit.store-unreachable', component: 'runtime.redis.composite-ratelimit', severity: 'warn',
		problemPrefix: 'The composite rate-limit store is unreachable; verdicts are decided on the in-process floor.',
		cause: 'A composite rate-limit decision could not reach Redis, and the limiter was created with an in-process floor, so this instance decided on its own.',
		consequence: 'Limits hold per instance while degraded: with N instances a client can be allowed up to N times each floor budget. Reported once per limiter; ratelimit_composite_storage_fallbacks_total counts every local verdict.',
		automaticRecovery: 'Yes: every decision tries Redis first, so cluster-wide limiting resumes as soon as the store answers.',
		nextAction: 'Check Redis connectivity and the breaker. If per-instance limits are not acceptable for this route, create the limiter without a floor so an unreachable store fails the call instead.',
		sources: ['src/redis/composite-ratelimit.js'], anchor: 'extensions-err-composite-ratelimit-store-floor'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.PRESENCE_ENVELOPE_OVERSIZED,
		event: 'redis.presence.envelope-oversized', component: 'runtime.redis.presence', severity: 'warn',
		problemPrefix: 'A presence event envelope exceeds maxEnvelopeBytes and was not relayed to other instances.',
		cause: 'A presence event (join, leave, or update) serialized larger than maxEnvelopeBytes, the bound every peer enforces before it parses an envelope. The event and size are in the attributes.',
		consequence: 'The event applied on this instance only. Other instances never received it, so their rosters are missing this change: a partial roster rather than an error anywhere else.',
		automaticRecovery: 'None for this event. A later event for the same entry that fits under the bound is relayed normally.',
		nextAction: 'Shrink the presence data - select fewer or smaller fields - or raise maxEnvelopeBytes on every instance together.',
		sources: ['src/redis/presence.js'], anchor: 'extensions-err-presence-envelope-oversized'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.PUBLISH_RATE_REMOTE_CAP,
		event: 'redis.publish-rate.remote-instances-capped', component: 'runtime.redis.publish-rate', severity: 'warn',
		problemPrefix: 'The publish-rate aggregator reached its sibling-instance bound; stale entries are evicted and envelopes past the bound are dropped.',
		cause: 'The aggregator is tracking as many sibling instances as its bound allows (the maxRemoteInstances attribute).',
		consequence: 'Cluster-wide publish rates can under-count while the bound holds, because evicted and dropped instances are missing from the sum. Reported once per aggregator.',
		automaticRecovery: 'Partial: an evicted instance is counted again once it publishes, if a slot is free.',
		nextAction: 'A cluster this large usually means a deployment misconfiguration or instances that exit without deactivating. Read cluster_publish_rate_remote_evicted_total and cluster_publish_rate_remote_dropped_total.',
		sources: ['src/redis/publish-rate.js'], anchor: 'extensions-err-publish-rate-remote-cap', link: 'https://svti.me/publish-rate-aggregator'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.REGISTRY_INDEX_BUCKET,
		event: 'redis.registry.index-bucket.large', component: 'runtime.redis.registry', severity: 'warn',
		problemPrefix: 'A registry secondary-index bucket is very large and keeps growing.',
		cause: 'One value of an indexed attribute (named in the attributes) is shared by more userIds than the per-bucket threshold.',
		consequence: 'Nothing is dropped - evicting from the index would make sendTo miss recipients - so the bucket and its memory keep growing. Reported once per attribute.',
		automaticRecovery: 'None; the bucket shrinks as those users disconnect.',
		nextAction: 'Index only the attributes sendTo filters on. A broad attribute that almost every user shares, such as a default role, makes one huge bucket without narrowing any sendTo.',
		sources: ['src/redis/registry.js'], anchor: 'extensions-err-registry-index-bucket', link: 'https://svti.me/registry-index'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.REGISTRY_USER_INDEX,
		event: 'redis.registry.user-index.large', component: 'runtime.redis.registry', severity: 'warn',
		problemPrefix: 'The cluster-wide registry user index is very large and keeps growing.',
		cause: 'The user index, kept on every instance, reached its size threshold.',
		consequence: 'Nothing is evicted - eviction would mis-route sendTo - so memory keeps growing: roughly 32 bytes of map state per entry on every instance. Reported once.',
		automaticRecovery: 'None; the index shrinks as users disconnect.',
		nextAction: 'Stop registering identities that are unique per connection (anonymous or random ids), or split the cluster.',
		sources: ['src/redis/registry.js'], anchor: 'extensions-err-registry-user-index', link: 'https://svti.me/registry-index'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.REGISTRY_ID_INVALID,
		event: 'redis.registry.id.invalid', component: 'runtime.redis.registry', severity: 'warn',
		problemPrefix: 'A connection registry option returned a value that cannot be an id, so nothing was registered for it. Return a string.',
		cause: 'identify or sessionIdentify (the option attribute) returned an object, an array, a function, a symbol, true, NaN or an infinite number. The returned attribute names the kind of value, never the value.',
		consequence: 'That user or app session is offline for lookup, request, requestSession, send, sendCoalesced and sendTo. Reported once per option and registry.',
		automaticRecovery: 'None; a connection that returns a usable id is registered.',
		nextAction: 'Return the text of the id, for example String(user._id) for a MongoDB ObjectId. A finite number or bigint is registered as its text; null, undefined, an empty string and false mean that the connection has no id.',
		sources: ['src/redis/registry.js'], anchor: 'extensions-err-registry-id-invalid'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.SESSION_UPGRADE_ANSWER,
		event: 'redis.session.upgrade-answer.empty', component: 'runtime.redis.session', severity: 'error',
		problemPrefix: 'The upgrade hook given to withHooks() returned a value that names no user, so the connection was refused with 401.',
		cause: 'The hook answered null, undefined, 0, NaN or an empty string, bare or as the user data of upgradeResponse(). Those are the answers of a lookup that found nobody. The message names the type of the answer.',
		consequence: 'The client cannot open its WebSocket, and no session is loaded for it. Reported at most once a minute for each withHooks() call.',
		automaticRecovery: 'None. The client retries by reconnecting, which runs the hook again.',
		nextAction: 'Return an object to accept, {} for a visitor without user data, and false to refuse.',
		sources: ['src/redis/session.js'], anchor: 'extensions-err-session-upgrade-answer'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.RELAY_EXPIRED,
		event: 'redis.relay.expired', component: 'runtime.redis.relay', severity: 'warn',
		problemPrefix: 'Queued Redis relays expired before submission.',
		cause: 'An earlier Redis request held the queue beyond the pending time limit.',
		consequence: 'Other instances can miss messages. Without metrics each bus reports at most once per minute.',
		automaticRecovery: 'Fresh messages proceed when the pending request settles. The bus schedules gap notices for affected topics.',
		nextAction: 'Inspect Redis latency and restore missed events from durable state.',
		sources: ['src/redis/_relay-queue.js'], anchor: 'extensions-err-relay-expired'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.PUBSUB_RELAY_BURST,
		event: 'redis.pubsub.relay-batch.burst', component: 'runtime.redis.pubsub', severity: 'warn',
		problemPrefix: 'The Redis relay queue refused a new envelope at its retained entry or byte bound.',
		cause: 'A publish, batch, coalesced or wire relay arrived while the queue already retained 8,192 envelopes, or while the envelopes it retains (queued, or submitted and not yet settled by Redis) left too few of its 8 MiB for this one. Sustained publishing faster than Redis accepts chunks causes it, and so does a single large envelope behind earlier queued work. publishBatched calls never reach this report: a call that does not fit is refused whole with RangeError before local delivery.',
		consequence: 'The new relay is dropped while its completed local delivery remains intact; remote peers can miss it. Reported once per overload episode and at most once a minute per bus; the suppressedEpisodes attribute counts the episodes since the previous report that were not reported, and every refused relay is counted in the queue_full drop metric.',
		automaticRecovery: 'Admission resumes as bounded chunks settle and retained capacity is released; the report re-arms once every retained envelope has settled and the queue is empty, and a minute has passed since the previous report.',
		nextAction: 'Reduce publish pressure or envelope sizes, inspect Redis latency and the relay queue metrics, and reconcile missed events from durable application state.',
		sources: ['src/redis/pubsub.js'], anchor: 'extensions-err-pubsub-relay-burst', link: 'https://svti.me/pubsub-burst'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.PUBSUB_SYSTEM_CHANNEL_REFUSED,
		event: 'redis.pubsub.system-channel.refused', component: 'runtime.redis.pubsub', severity: 'warn',
		problemPrefix: 'A connection was not subscribed to the bus\'s systemChannel, so it gets no degraded or recovered events.',
		cause: 'The bus\'s open hook uses the adapter\'s tracked server-side subscription helper, which refused the connection because it closed or reached the per-connection subscription cap. The reason attribute is INTERNAL_ERROR for either refusal. Application subscribe hooks do not authorize this bus-owned channel. Reported only for a bus with a breaker, the only kind that publishes degraded and recovered events.',
		consequence: 'Connections refused this way get every other message, but not the degraded and recovered events this bus publishes on the systemChannel. Reported once per bus.',
		automaticRecovery: 'None; a connection is subscribed once, when it opens.',
		nextAction: 'Run the bus\'s open hook before code that subscribes the connection to enough other topics to reach the adapter cap. If the connection closed, no recovery is needed. If health events are not required, create the bus with systemChannel: false.',
		sources: ['src/redis/pubsub.js'], anchor: 'extensions-err-pubsub-system-channel-refused'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.SHARDED_RELAY_BURST,
		event: 'redis.sharded-pubsub.relay-batch.channel-burst', component: 'runtime.redis.sharded-pubsub', severity: 'warn',
		problemPrefix: 'The sharded Redis relay queue refused a new envelope at its retained entry or byte bound.',
		cause: 'A publish, batch, coalesced or wire relay arrived while the queue already retained 8,192 envelopes, or while the envelopes it retains (queued, or submitted and not yet settled by Redis) left too few of its 8 MiB for this one. Sustained publishing faster than Redis accepts chunks causes it, and so does a single large envelope behind earlier queued work. publishBatched calls never reach this report: a call that does not fit is refused whole with RangeError before local delivery.',
		consequence: 'The new relay is dropped while its completed local delivery remains intact; remote peers can miss it. Reported once per overload episode and at most once a minute per bus; the suppressedEpisodes attribute counts the episodes since the previous report that were not reported, and every refused relay is counted in the queue_full drop metric.',
		automaticRecovery: 'Admission resumes as bounded chunks settle and retained capacity is released; the report re-arms once every retained envelope has settled and the queue is empty, and a minute has passed since the previous report.',
		nextAction: 'Reduce publish pressure or envelope sizes, inspect Redis latency and the relay queue metrics, and reconcile missed events from durable application state.',
		sources: ['src/redis/sharded-pubsub.js'], anchor: 'extensions-err-sharded-relay-burst', link: 'https://svti.me/sharded-bus-burst'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.PUBSUB_RELAY_CODEC_FAILED,
		event: 'redis.pubsub.relay.codec.failed', component: 'runtime.redis.pubsub', severity: 'error',
		problemPrefix: 'A relayed wire codec failed to encode on this instance; its subscribers received that frame as JSON.',
		cause: 'A shared publishWire relayed by another instance named a codec registered on this one, and re-encoding it here for this instance\'s binary-capable subscribers threw or returned something other than a Uint8Array, null or undefined. The publishing instance may never have called the codec for that value, because it had no capable subscriber of its own.',
		consequence: 'The frame still reaches every subscriber on this instance: all of them receive its JSON envelope, and the next frame is encoded again. Nothing is thrown into the subscriber, so the bus keeps receiving. Reported once per codec and failure kind per minute; a later event with a repeated count above zero summarizes the rest of that minute: repeated counts the relayed frames whose encode failed and were not reported on their own, and its connections attribute is null. Each bus tracks up to 1,024 active codec and failure-kind pairs. Further pairs receive JSON with failure reports dropped until a window opens.',
		automaticRecovery: 'Yes, from the next frame the codec encodes.',
		nextAction: 'Read the failure attribute (encode-threw or invalid-payload) and the capability attribute, which names the codec; connections counts the local subscribers of the frame\'s topic that advertise the capability, or is null when the platform cannot list them. Make the codec total over every value the application publishes with it, or decline a value it cannot encode by returning null. The codec\'s error message is not reported because it can echo the payload; reproduce with the same value in a test.',
		sources: ['src/redis/pubsub.js'], anchor: 'extensions-err-pubsub-relay-codec-failed'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.SHARDED_RELAY_CODEC_FAILED,
		event: 'redis.sharded-pubsub.relay.codec.failed', component: 'runtime.redis.sharded-pubsub', severity: 'error',
		problemPrefix: 'A relayed wire codec failed to encode on this instance; its subscribers received that frame as JSON.',
		cause: 'A shared publishWire relayed by another instance named a codec registered on this one, and re-encoding it here for this instance\'s binary-capable subscribers threw or returned something other than a Uint8Array, null or undefined. The publishing instance may never have called the codec for that value, because it had no capable subscriber of its own.',
		consequence: 'The frame still reaches every subscriber on this instance: all of them receive its JSON envelope, and the next frame is encoded again. Nothing is thrown into the subscriber, so the bus keeps receiving. Reported once per codec and failure kind per minute; a later event with a repeated count above zero summarizes the rest of that minute: repeated counts the relayed frames whose encode failed and were not reported on their own, and its connections attribute is null. Each bus tracks up to 1,024 active codec and failure-kind pairs. Further pairs receive JSON with failure reports dropped until a window opens.',
		automaticRecovery: 'Yes, from the next frame the codec encodes.',
		nextAction: 'Read the failure attribute (encode-threw or invalid-payload) and the capability attribute, which names the codec; connections counts the local subscribers of the frame\'s topic that advertise the capability, or is null when the platform cannot list them. Make the codec total over every value the application publishes with it, or decline a value it cannot encode by returning null. The codec\'s error message is not reported because it can echo the payload; reproduce with the same value in a test.',
		sources: ['src/redis/sharded-pubsub.js'], anchor: 'extensions-err-sharded-relay-codec-failed'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.REDIS_DUPLICATES,
		event: 'redis.client.duplicates.excessive', component: 'runtime.redis.client', severity: 'warn',
		problemPrefix: 'One Redis client has spawned more duplicate connections than a process should need.',
		cause: 'Modules that each take their own subscriber connection were constructed many times, usually per request or per connection instead of once at startup.',
		consequence: 'Every duplicate is a real socket to Redis, so a leak ends at the server connection limit. Reported once per client.',
		automaticRecovery: 'Duplicates are released as they end; the leak itself continues until the code changes.',
		nextAction: 'Find the module constructed repeatedly without a matching deactivate or destroy, and construct it once at startup.',
		sources: ['src/redis/index.js'], anchor: 'extensions-err-redis-duplicates', link: 'https://svti.me/redis-duplicates'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.SMOOTH_OWNER_FALLBACK,
		event: 'redis.smooth.relay-owner.unresolved', component: 'runtime.redis.smooth', severity: 'warn',
		problemPrefix: 'The smooth relay channel owner could not be resolved; publishes are pinned to a fallback master.',
		cause: 'The cluster did not report which master owns the relay channel, typically while the topology is changing.',
		consequence: 'Publishes go through the first master so broadcast order is kept; delivery continues. Reported once per relay.',
		automaticRecovery: 'Delivery continues through the fallback master without intervention.',
		nextAction: 'None if the cluster was resharding. On a stable cluster, check that every master is reachable from this instance.',
		sources: ['src/redis/smooth-cluster.js'], anchor: 'extensions-err-smooth-owner-fallback'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.SMOOTH_EPOCH_MISSING,
		event: 'redis.smooth.epoch.missing', component: 'runtime.redis.smooth', severity: 'error',
		problemPrefix: 'A smooth cluster call arrived without an ownership epoch; the caller predates the SmoothCluster ownershipVersion 1 contract.',
		cause: 'svelte-realtime older than 0.6.0-next.92 drives the coordinator with boolean leases and epoch-less relays. The method attribute names the first such call.',
		consequence: 'Each such call is refused: renewals answer null, releases answer false, and broadcasts, acks, sync replies and snapshot writes are not sent, so clustered live.smooth topics do not work. Reported once per coordinator.',
		automaticRecovery: 'None.',
		nextAction: 'Use a supported svelte-realtime version with ownershipVersion 1 on every instance.',
		sources: ['src/redis/smooth-cluster.js'], anchor: 'extensions-err-smooth-epoch-missing'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.SMOOTH_LEASE_FAILED,
		event: 'redis.smooth.lease.failed', component: 'runtime.redis.smooth', severity: 'error',
		problemPrefix: 'A smooth ownership lease call failed at Redis.',
		cause: 'Redis rejected the acquire or renew script: the server is unreachable or out of memory, or the Redis user lacks EVALSHA/EVAL, TIME (called inside the acquire script) or the smooth:* key pattern. The method attribute names the call.',
		consequence: 'svelte-realtime treats the failure as not owning: no instance starts ticking the topic, and an owner whose renewal failed stops. Reported once per failure streak.',
		automaticRecovery: 'The next acquire or renew that succeeds re-arms this report.',
		nextAction: 'Check Redis connectivity, and that the Redis user may run scripts that call TIME and use keys matching smooth:*.',
		sources: ['src/redis/smooth-cluster.js'], anchor: 'extensions-err-smooth-lease-failed'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.SMOOTH_RELAY_BACKLOG,
		event: 'redis.smooth.relay.backlog', component: 'runtime.redis.smooth', severity: 'warn',
		problemPrefix: 'Smooth owner frames exceeded a topic or shared backlog limit. The relay dropped queued frames.',
		cause: 'Owners queued frames faster than Redis accepted them. Each topic can queue 64 waiting calls of up to 1024 frames each. All topics together can queue 32 MiB per relay.',
		consequence: 'The relay drops the oldest waiting calls in affected queues. The shared limit can cause drops on other topics. The next update restores entity state, but one-shot events are lost. Reported once until a topic queue drains.',
		automaticRecovery: 'Relaying continues with the newest frames once the call in flight settles.',
		nextAction: 'Check Redis latency and connectivity from this instance.',
		sources: ['src/redis/smooth-cluster.js'], anchor: 'extensions-err-smooth-relay-backlog'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.SMOOTH_ROOM_UNLISTED,
		event: 'redis.smooth.room.unlisted', component: 'runtime.redis.smooth', severity: 'warn',
		problemPrefix: 'A smooth sync request targeted a topic outside roomTopics; visitors on this server cannot receive that world, so roomTopics must name every topic they can join.',
		cause: 'createSmoothCluster was configured with roomTopics, and requestSync was called for a smooth topic whose base topic is not in that list. The topic name is omitted because topics can carry user, board or tenant identifiers.',
		consequence: 'This server neither owns nor subscribes to the unlisted topic, so visitors connected here receive no broadcasts for it and their join times out to an empty world. Reported once per streak (60 s quiet window); the requests attribute counts unlisted sync requests since coordinator creation.',
		automaticRecovery: 'None while roomTopics omits the topic.',
		nextAction: 'Add every exact logical wire topic visitors of this server can join to roomTopics (the base topic covers its cells), or leave roomTopics unset on servers whose visitors join topics created at run time (per board, match or tenant).',
		sources: ['src/redis/smooth-cluster.js'], anchor: 'extensions-err-smooth-room-unlisted'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.SMOOTH_COMMANDS_DROPPED,
		event: 'redis.smooth.commands.dropped', component: 'runtime.redis.smooth', severity: 'warn',
		problemPrefix: 'A player sent smooth commands faster than this server forwards them to the room owner. The excess was dropped.',
		cause: 'One player sent more than 256 command batches for one room within 400 ms. The default client sends 60 a second, and after a stall of the connection or of this server they arrive all at once, so a stall of more than four seconds can cause this. So can a modified client, or one with a very high or unlimited cmdRate.',
		consequence: 'Only the excess commands of that player in that room are lost. Other players and rooms are unaffected. Reported once per streak (60 s quiet window); the batches attribute counts dropped batches since coordinator creation.',
		automaticRecovery: 'The next 400 ms window accepts commands again.',
		nextAction: 'Check this server for a blocked event loop and the player for an unstable connection. Lower cmdRate if your own client sends this fast. If one player keeps exceeding the limit, throttle that player in the WebSocket message hook.',
		sources: ['src/redis/smooth-cluster.js'], anchor: 'extensions-err-smooth-commands-dropped'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.SMOOTH_SHOTS_DROPPED,
		event: 'redis.smooth.shots.dropped', component: 'runtime.redis.smooth', severity: 'warn',
		problemPrefix: 'A player sent shots faster than this server forwards them to the room owner. The excess was dropped.',
		cause: 'One player sent more than 256 shots for one room within 400 ms. After a stall of the connection or of this server all held back shots arrive at once, so rapid fire during a long stall can cause this. So can a client that calls shoot() in a loop, or a modified one.',
		consequence: 'Only the excess shots of that player in that room are lost, and they hit nothing. Commands, other players and other rooms are unaffected. Reported once per streak (60 s quiet window); the shots attribute counts dropped shots since coordinator creation.',
		automaticRecovery: 'The next 400 ms window accepts shots again.',
		nextAction: 'Check that the app calls shoot() once per shot, then check this server for a blocked event loop and the player for an unstable connection. If one player keeps exceeding the limit, throttle that player in the WebSocket message hook.',
		sources: ['src/redis/smooth-cluster.js'], anchor: 'extensions-err-smooth-shots-dropped'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.RESUME_TOPICS_TRUNCATED,
		event: 'replay.resume.topics-truncated', component: 'runtime.replay', severity: 'warn',
		problemPrefix: 'A resume request presented more topics than the per-request bound; the remainder were not resumed.',
		cause: 'A client asked to resume more topics in one request than the accepted attribute allows.',
		consequence: 'The first topics up to the bound were resumed; the rest were neither inspected nor resumed, so they start without replay. Reported at most once per interval (intervalMs attribute) per store.',
		automaticRecovery: 'None for that request.',
		nextAction: 'Give the client fewer topics per connection, or spread its subscriptions across connections.',
		sources: ['src/shared/replay-helpers.js'], anchor: 'extensions-err-resume-topics-truncated'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.RESUME_REPLAY_FAILED,
		event: 'replay.resume.replay-failed', component: 'runtime.replay', severity: 'error',
		problemPrefix: 'A resume gap-fill failed for one or more topics; those topics were told to rehydrate.',
		cause: 'The replay store read for a resumed topic failed: the store is unreachable or slow, the circuit breaker is open, or the Redis or Postgres user lacks a permission the read needs. The error attribute names one such failure by name and code; its message is withheld because it can echo a topic key.',
		consequence: 'Each failed topic gets an end frame with truncated: true on its __replay: channel, so the client re-reads that topic instead of gap-filling it, and the adapter falls back to its conservative floor for that topic; the other topics of the request resume normally. Reported at most once per interval (intervalMs attribute) per store; the failed attribute counts every failed topic since the previous report.',
		automaticRecovery: 'Yes: the next resume reads the store again, and a configured breaker re-probes on its own.',
		nextAction: 'Check connectivity to the replay store and the breaker state; the error code names the failure class.',
		sources: ['src/shared/replay-helpers.js'], anchor: 'extensions-err-resume-replay-failed'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.HEALTH_POLICY,
		event: 'health.policy.failed', component: 'runtime.health', severity: 'warn',
		problemPrefix: 'The health notice omitted a field or the policy details.',
		cause: 'The named policy callback threw or returned a retired or invalid field.',
		consequence: 'Clients still receive the transition. Only bannerCopy is removed from an otherwise valid result. Other failures omit all policy details. The first failure in a streak reports the field without values or exception text.',
		automaticRecovery: 'The next transition retries the callback. A successful call resets reporting for that callback.',
		nextAction: 'Check the named field in the mitigation or recovery callback. Replace bannerCopy with messageKey and messageParams.',
		sources: ['src/shared/delivery-hints.js'], anchor: 'extensions-err-health-policy'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.PROMETHEUS_COLLECTOR,
		event: 'prometheus.collector.failed', component: 'runtime.prometheus', severity: 'warn',
		problemPrefix: 'A gauge collector failed and the scrape omitted that gauge.',
		cause: 'The collector threw synchronously or returned a promise without setting a sample.',
		consequence: 'Other metrics remain available. The first failure in a streak reports the metric name without any samples or exception text.',
		automaticRecovery: 'Each scrape retries collection. A successful collection restores the gauge and resets reporting.',
		nextAction: 'Check the named gauge. Fetch remote values outside the collector and publish a synchronous snapshot.',
		sources: ['src/prometheus/index.js'], anchor: 'extensions-err-prometheus-collector'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.PROMETHEUS_SERIES_CAP,
		event: 'prometheus.series.cap-reached', component: 'runtime.prometheus', severity: 'warn',
		problemPrefix: 'A metric reached its maxSeries cap; new label sets for it are dropped.',
		cause: 'The metric named in the attributes has as many distinct label sets as its maxSeries allows.',
		consequence: 'Existing series keep updating; observations for any new label set are dropped. prometheus_series_dropped_total counts the drops. Reported once per metric.',
		automaticRecovery: 'None while the cap holds.',
		nextAction: 'Raise maxSeries if the cardinality is legitimate; otherwise map labels to fewer classes (a custom mapTopic or mapKey can produce unbounded values, while the default collapses identifiers to all).',
		sources: ['src/prometheus/index.js'], anchor: 'extensions-err-prometheus-series-cap'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.POSTGRES_TASKS_SWEEP,
		event: 'postgres.tasks.sweep.failed', component: 'runtime.postgres.tasks', severity: 'error',
		problemPrefix: 'A background task sweep failed.',
		cause: 'The dispatch, recovery, or cleanup sweep (named in the sweep attribute) threw: Postgres unreachable, or a schema mismatch such as a table managed with autoMigrate: false that lacks a column this release reads.',
		consequence: 'That sweep did nothing: pending tasks are not dispatched, stuck ones are not reclaimed, or terminal rows are not deleted. Reported once per failure streak per sweep.',
		automaticRecovery: 'Yes: every interval retries, and the first success resumes normal work and re-arms this report.',
		nextAction: 'Read the error attribute. A missing-column error means the table needs the ALTER TABLE statements from the migration guide; otherwise check Postgres connectivity and the breaker.',
		sources: ['src/postgres/tasks.js'], anchor: 'extensions-err-postgres-tasks-sweep'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.POSTGRES_BACKGROUND_QUEUE_SAMPLE,
		event: 'postgres.background.queue.sample.failed', component: 'runtime.postgres.background-queue', severity: 'warn',
		problemPrefix: 'PostgreSQL background queue sampling failed.',
		cause: 'The sampling connection could not acquire or retain its session, or the queue depth query failed or exceeded its deadline.',
		consequence: 'Queue depth and age cannot be refreshed. The failed sampling connection is retired. Work dispatch continues independently.',
		automaticRecovery: 'Yes: sampling retries with backoff up to 30 seconds. The failure is reported once per streak.',
		nextAction: 'Check the error code and PostgreSQL server logs for connectivity, schema or slow query problems.',
		sources: ['src/shared/background-queue.js'], anchor: 'extensions-err-postgres-background-queue-sample'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.REDIS_CLIENT,
		event: 'redis.client.failed', component: 'runtime.redis.client', severity: 'error',
		problemPrefix: 'The Redis client reported an error.',
		cause: 'The main ioredis connection emitted an error: the server is unreachable, refused the connection, or dropped it.',
		consequence: 'Commands on this client fail or queue until the connection is restored; modules report their own failures on top of this one.',
		automaticRecovery: 'The Redis client owns reconnection; once ready again, one info diagnostic records how long it was away.',
		nextAction: 'Check Redis reachability and credentials; the error attribute carries the redacted cause.',
		sources: ['src/shared/redis-connection.js'], anchor: 'extensions-err-redis-client'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.REDIS_START_WAITING,
		event: 'redis.start.waiting', component: 'runtime.redis.client', severity: 'error',
		problemPrefix: 'Redis does not answer, so the start waits for it.',
		cause: 'The application awaits activate() of a bus or the publish-rate aggregator in init, or load() of a function library, and nothing answers at the address of the Redis client: Redis is not up yet, or the address is wrong.',
		consequence: 'The awaited call stays pending, and with it the rest of init. The server already answers requests that do not need Redis; its readiness check says 503. Reported once until Redis answers.',
		automaticRecovery: 'The start tries again when the client connects, and at the latest after 1, 2, 4 and up to 30 seconds. One info diagnostic says when it goes on. A refusal, such as a wrong password, ends the wait and rejects the call.',
		nextAction: 'Start Redis, or correct the address. The address and error attributes say where the client tried to connect and why that failed.',
		sources: ['src/shared/redis-start.js'], anchor: 'extensions-err-redis-start-waiting'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.REDIS_RESUBSCRIBE,
		event: 'redis.subscriber.resubscribe.failed', component: 'runtime.redis.subscriber', severity: 'error',
		problemPrefix: 'Redis refused a subscription restored after a reconnect.',
		cause: 'A subscriber connection reconnected, or on a Redis Cluster its subscriptions moved to a new node connection after the previous one ended, and Redis refused the SUBSCRIBE, PSUBSCRIBE or SSUBSCRIBE that restores one of its channels, for example NOPERM after the Redis user lost access to the channel, which is itself what makes Redis close a subscribed connection.',
		consequence: 'Messages on the refused channels do not reach this instance, while the module that owns the connection still treats them as subscribed. The owner attribute names that module, kind the subscription type of the first refused channel and refused how many channels were refused; channel names are not logged. Reported once per failure streak per subscriber.',
		automaticRecovery: 'Refused channels are retried with a backoff from 1 to 30 seconds while the connection stays up, and again after every reconnect or move to a new cluster node connection, until Redis accepts them or the module releases them. Channels Redis accepts are restored at once.',
		nextAction: 'Grant the Redis user the channels this package subscribes to, or restore the server configuration that changed; the next retry restores the subscription.',
		sources: ['src/shared/redis-subscriber.js'], anchor: 'extensions-err-redis-resubscribe'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.REDIS_SUBSCRIBER_INTERRUPTED,
		event: 'redis.subscriber.interrupted', component: 'runtime.redis.subscriber', severity: 'error',
		problemPrefix: 'A Redis subscriber disconnected before it could restore its channels.',
		cause: 'A standalone subscriber reconnected and lost the connection again before Redis acknowledged all its subscriptions.',
		consequence: 'This instance can miss messages until its subscriptions return. The owner attribute names the module. Each subscriber reports the interruption once per outage.',
		automaticRecovery: 'The minimum reconnect delay doubles from 100 ms to 2 seconds until the channels are restored or released. The configured retryStrategy can wait longer or stop.',
		nextAction: 'Check the Redis server and any proxy between it and this instance for connections closed after login.',
		sources: ['src/shared/redis-subscriber.js'], anchor: 'extensions-err-redis-subscriber-interrupted'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.REDIS_SUBSCRIBER_SILENT,
		event: 'redis.subscriber.silent', component: 'runtime.redis.subscriber', severity: 'error',
		problemPrefix: 'A Redis subscriber connection stopped answering and was closed.',
		cause: 'Nothing came in over the connection within timeoutMs milliseconds of a PING, or a new connection stayed in its handshake for timeoutMs (a whole PING round). Subscriber connections are asked every 30 seconds because one that only receives notices no failure on its own: a host that died or was cut off without closing the socket, or a NAT or load balancer that dropped the idle flow, leaves it open and silent until TCP keepalive gives up, about two hours at the operating system default. A server blocked for longer than timeoutMs by one command reads the same way.',
		consequence: 'Messages published on the connection\'s channels while it was silent, or before its channels are restored, may not have reached this instance. The owner attribute names the module that owns it, and master the node id of the master a per-master connection belongs to. Reported once per streak per subscriber, or per master for the per-master connections, until a PING there is answered again.',
		automaticRecovery: 'The connection is closed at once. A standalone subscriber reconnects and restores its channels; on a Redis Cluster a module subscriber moves its channels to another node, and the per-master connections of the sharded bus and of the presence keyspace cleanup are opened again on their master once the cluster lists it.',
		nextAction: 'Check the network path to the Redis node and its health. If it repeats while the server is healthy, look for commands that block it for seconds (SLOWLOG) and for a proxy that drops idle connections.',
		sources: ['src/shared/redis-subscriber.js'], anchor: 'extensions-err-redis-subscriber-silent'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.REDIS_SUBSCRIBER_UNREACHABLE,
		event: 'redis.subscriber.unreachable', component: 'runtime.redis.subscriber', severity: 'error',
		problemPrefix: 'No node of the Redis Cluster accepted a subscriber connection.',
		cause: 'A connection to every node the subscriber\'s Cluster knows ended before a command on it succeeded: the nodes are down or unreachable from this host, refuse the login or the connection (maxclients), or every one of them moved to a new address, as a rolling restart without stable addresses does. The nodes attribute is how many nodes it knows, and the error attribute the last error such a connection raised, when one did.',
		consequence: 'Messages on the subscriber\'s channels do not reach this instance until a node accepts it. The owner attribute names the module that owns it. Reported once per failure streak per subscriber.',
		automaticRecovery: 'The subscriber reads the cluster slot map again and keeps trying with a delay of up to 2 seconds. When no node it knows answers that read either, its Cluster reconnects through the startup nodes, which looks their addresses up again. The attempts of that reconnect, and of one a slot map read of the subscriber set off (a node with no slots answers with an empty map, on which ioredis drops every node), are spaced as the node connections are redialled, growing to 2 seconds, or longer when clusterRetryStrategy asks, and do not stop until the Cluster is ready again, even when the strategy would give up. ioredis raises an error for an attempt whose slot map read reaches no node, which the owning module reports as its subscriber error. A connection that works ends the streak and re-arms this report.',
		nextAction: 'Check that the cluster nodes are up, reachable from this host and accept the configured credentials. When node addresses change on restart, give the Cluster startup nodes that resolve to the current ones, such as a DNS name.',
		sources: ['src/shared/redis-subscriber.js'], anchor: 'extensions-err-redis-subscriber-unreachable'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.PUBSUB_SUBSCRIBER,
		event: 'redis.pubsub.subscriber.failed', component: 'runtime.redis.pubsub', severity: 'error',
		problemPrefix: 'The pub/sub bus subscriber connection reported an error.',
		cause: 'The dedicated connection that receives relayed publishes from other instances emitted an error.',
		consequence: 'Publishes from other instances are not delivered locally while the subscriber is down; local publishes are unaffected.',
		automaticRecovery: 'The Redis client owns reconnection; once the subscriber restores its channel, one info diagnostic records how long it was away and that clients were asked to reload.',
		nextAction: 'Inspect Redis connectivity and verify cross-instance delivery resumes.',
		sources: ['src/redis/pubsub.js'], anchor: 'extensions-err-pubsub-subscriber'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.PUBSUB_ACTIVATION,
		event: 'redis.pubsub.activation.failed', component: 'runtime.redis.pubsub', severity: 'error',
		problemPrefix: 'The pub/sub bus could not activate on this platform.',
		cause: 'The supplied worker platform does not implement its declared contract.',
		consequence: 'The open hook leaves the connection open. This platform cannot receive bus traffic until activation succeeds.',
		automaticRecovery: 'The next open hook retries activation. The bus reports a contract mismatch once until a successful activation or deactivation.',
		nextAction: 'Check the worker platform against platformContract and supply the missing member or correct the contract.',
		sources: ['src/redis/pubsub.js'], anchor: 'extensions-err-pubsub-activation'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.PUBSUB_SUBSCRIBE,
		event: 'redis.pubsub.subscribe.failed', component: 'runtime.redis.pubsub', severity: 'error',
		problemPrefix: 'The pub/sub bus could not subscribe to its channel.',
		cause: 'SUBSCRIBE on the bus\'s dedicated connection was rejected: the Redis user may not subscribe to the channel (NOPERM), or the connection failed while subscribing. On a bus with a breaker, an open breaker refuses the activation before it reaches Redis.',
		consequence: 'Publishes from other instances do not reach this instance until an activation succeeds; local publishes and the WebSocket connections are unaffected. Reported once per failure streak.',
		automaticRecovery: 'The connection is closed. The bus activates again on the next open hook, on a retry that backs off from one to thirty seconds until deactivate(), and as soon as its breaker admits a probe or recovers; an activation that succeeds logs one info diagnostic with how long the subscriber was away and that clients were asked to reload, and re-arms this report.',
		nextAction: 'Check Redis connectivity and that the Redis user may SUBSCRIBE to the bus channel.',
		sources: ['src/redis/pubsub.js'], anchor: 'extensions-err-pubsub-subscribe'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.PUBSUB_SUBSCRIBER_ENDED,
		event: 'redis.pubsub.subscriber.ended', component: 'runtime.redis.pubsub', severity: 'error',
		problemPrefix: 'The pub/sub bus subscriber connection ended for good.',
		cause: 'The dedicated connection that receives relayed publishes from other instances ended and will not reconnect: the retryStrategy of the Redis client gave up after a disconnect (CLIENT KILL, a server restart, a network failure), or the connection was closed. On a Redis Cluster, the Cluster subscriber ended because clusterRetryStrategy gave up.',
		consequence: 'Publishes from other instances do not reach this instance until a new subscriber holds the channel; local publishes are unaffected, and the bus reports itself inactive meanwhile. Reported once per failure streak; a failed activation in the same streak is not reported again as EXTENSIONS-ERR-PUBSUB-SUBSCRIBE.',
		automaticRecovery: 'The bus activates again with a fresh subscriber connection after 1 s, then with the delay doubling up to 30 s while activations fail, and at once when its breaker admits a probe or recovers. On a bus with a breaker, the clients on systemChannel get a `recovered` event with `recovery: { refetch: true }` once the channel is held again. An activation that succeeds logs one info diagnostic stating how long the subscriber was away and that clients were asked to reload, and re-arms this report.',
		nextAction: 'Check Redis connectivity, and give the client a retryStrategy that keeps reconnecting if the subscriber should not need replacing.',
		sources: ['src/redis/pubsub.js'], anchor: 'extensions-err-pubsub-subscriber-ended'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.CRDT_SUBSCRIBER,
		event: 'redis.crdt.subscriber.failed', component: 'runtime.redis.crdt', severity: 'error',
		problemPrefix: 'The CRDT relay subscriber connection reported an error.',
		cause: 'The dedicated connection that receives CRDT updates from other instances emitted an error.',
		consequence: 'Updates from other instances are not applied locally while the subscriber is down, and they are not replayed when it reconnects: the relay keeps no backlog, and a replica syncs from its peers only when its document is loaded on this instance.',
		automaticRecovery: REDIS_RECONNECTS + ' Updates missed during the outage are not recovered automatically.',
		nextAction: 'Restore Redis connectivity. Documents that received remote updates during the outage stay diverged on this instance until they are loaded again, which syncs them from live peers: after every local editor of the document has left, or after a restart.',
		sources: ['src/redis/crdt.js'], anchor: 'extensions-err-crdt-subscriber'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.CRDT_HANDLER,
		event: 'redis.crdt.handler.failed', component: 'runtime.redis.crdt', severity: 'error',
		problemPrefix: 'A CRDT relay message handler threw; the relay listener stays active.',
		cause: 'A handler registered through onMessage() threw synchronously or returned a rejected promise while processing a relayed CRDT envelope.',
		consequence: 'That relayed frame was not applied, while subsequent frames continue to arrive. Each coordinator counts handler throws and reports the first one, and again after a minute without any; an onError option, when set, still sees every failure.',
		automaticRecovery: 'The subscriber stays subscribed and delivers later relayed frames normally.',
		nextAction: 'Inspect the handler and redacted error attributes and fix the throwing handler or downstream publish failure.',
		sources: ['src/redis/crdt.js'], anchor: 'extensions-err-crdt-handler'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.CRDT_VERSION,
		event: 'redis.crdt.version.mismatch', component: 'runtime.redis.crdt', severity: 'warn',
		problemPrefix: 'The CRDT relay dropped a frame from an incompatible peer.',
		cause: 'Workers sharing the Redis relay use different CRDT envelope versions.',
		consequence: 'Edits may diverge. Each coordinator counts the dropped frames and reports the first one, and again after a minute without any.',
		automaticRecovery: 'Compatible frames still pass. Redis does not replay dropped frames.',
		nextAction: 'Stop all workers, deploy the same version on every instance and check that replicas agree before accepting new edits.',
		sources: ['src/redis/crdt.js'], anchor: 'extensions-err-crdt-version'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.REVOCATION_HISTORY_LOST,
		event: 'redis.revocation.history.lost', component: 'runtime.redis.revocation', severity: 'warn',
		problemPrefix: 'Redis lost revocation history, so this server ends its identified connections and starts anew.',
		cause: 'Redis no longer has the last revocation this server read or wrote, or its registration. Redis restarted without its latest writes, failed over to a replica that was behind, or keys of the namespace were removed. The attribute reason says what was missing: registration_missing also means that another server noticed first.',
		consequence: 'Every connection with an identity on every server closes with 1013 and its holds are released. Only your upgrade hook now keeps out somebody whose revocation is gone. Reported once until the server has caught up.',
		automaticRecovery: 'The server registers again and reads the revocations Redis still has. The clients reconnect by themselves and pass the upgrade hook.',
		nextAction: 'Check the persistence and replication of Redis. If a server keeps refusing connections afterwards, an entry of the stream cannot be read: delete the four keys of the namespace, and all servers start anew.',
		sources: ['src/redis/revocation.js'], anchor: 'extensions-err-revocation-history-lost'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.REVOCATION_TRACKED_FULL,
		event: 'redis.revocation.tracked.full', component: 'runtime.redis.revocation', severity: 'warn',
		problemPrefix: 'This server already tracks as many identities as maxTracked allows and refuses further ones.',
		cause: 'More different identities are connected to this server, or held after a disconnect, than the maxTracked option of its revocation registry allows. Every value that key() returns counts, also one your app gives to guests.',
		consequence: 'Further identities close with 1013 until a tracked one has left. Tracked identities and connections without an identity are not affected. Reported for the first refusal, and again after a minute without any.',
		automaticRecovery: 'The clients retry by themselves and get in when there is room.',
		nextAction: 'Raise maxTracked above the number of identities one server holds, or return null from key() for visitors you never revoke.',
		sources: ['src/redis/revocation.js'], anchor: 'extensions-err-revocation-tracked-full'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.AGGREGATE_GENERATION_CONNECTION,
		event: 'redis.aggregate-generations.connection.failed', component: 'runtime.redis.aggregate-generations', severity: 'error',
		problemPrefix: 'The aggregate generation store connection reported an error.',
		cause: 'The connection that durability: \'replicated\' gives the store emitted an error.',
		consequence: 'Store operations fail while it is down; svelte-realtime keeps a reset aggregate closed and reports FORGET_INCOMPLETE until a retry succeeds. Reported once until the connection is ready again.',
		automaticRecovery: REDIS_RECONNECTS + ' A connection that ended is replaced on the next operation.',
		nextAction: 'Inspect Redis connectivity, then retry the erasures that reported FORGET_INCOMPLETE with their tokens.',
		sources: ['src/redis/aggregate-generations.js'], anchor: 'extensions-err-aggregate-generation-connection'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.SMOOTH_SUBSCRIBER,
		event: 'redis.smooth.subscriber.failed', component: 'runtime.redis.smooth', severity: 'error',
		problemPrefix: 'The smooth relay subscriber connection reported an error.',
		cause: 'The dedicated connection that receives smooth relay commands, broadcasts and sync replies from other instances emitted an error.',
		consequence: 'Relay traffic from other instances is not received while the subscriber is down. Reported once per streak (60 s quiet window).',
		automaticRecovery: REDIS_RECONNECTS,
		nextAction: 'Inspect Redis connectivity and verify relay traffic resumes.',
		sources: ['src/redis/smooth-cluster.js'], anchor: 'extensions-err-smooth-subscriber'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.SMOOTH_HANDLER,
		event: 'redis.smooth.handler.failed', component: 'runtime.redis.smooth', severity: 'error',
		problemPrefix: 'A smooth relay message handler threw; the relay listener stays active.',
		cause: 'A handler registered through onMessage() threw synchronously or returned a rejected promise while processing a relayed smooth frame.',
		consequence: 'That relayed frame was dropped, while subsequent frames continue to arrive. Each coordinator counts handler throws and reports the first one, and again after a minute without any; an onError option, when set, still sees every failure.',
		automaticRecovery: 'The subscriber stays subscribed and delivers later relayed frames normally.',
		nextAction: 'Inspect the handler and redacted error attributes and fix the throwing handler or downstream delivery failure.',
		sources: ['src/redis/smooth-cluster.js'], anchor: 'extensions-err-smooth-handler'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.TOPIC_BROADCAST_SUBSCRIBER,
		event: 'redis.topic-broadcast.subscriber.failed', component: 'runtime.redis.topic-broadcast', severity: 'error',
		problemPrefix: 'The topic-broadcast subscriber connection reported an error.',
		cause: 'The dedicated connection that receives broadcasts from other instances emitted an error.',
		consequence: 'Broadcasts from other instances are not delivered locally while the subscriber is down.',
		automaticRecovery: REDIS_RECONNECTS,
		nextAction: 'Inspect Redis connectivity and verify cross-instance broadcasts resume.',
		sources: ['src/redis/topic-broadcast.js'], anchor: 'extensions-err-topic-broadcast-subscriber'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.CRDT_SUBSCRIBE,
		event: 'redis.crdt.subscribe.failed', component: 'runtime.redis.crdt', severity: 'error',
		problemPrefix: 'The CRDT relay could not subscribe to its channel.',
		cause: 'SUBSCRIBE on the dedicated connection was rejected: the Redis user may not subscribe to the channel (NOPERM), or the connection failed while subscribing.',
		consequence: 'Updates and sync requests from other instances do not reach this instance until a subscribe succeeds. Reported once per failure streak; an onError option, when set, still sees every failure.',
		automaticRecovery: 'The connection is closed and the next relay subscribes on a fresh one; a subscribe that succeeds re-arms this report.',
		nextAction: 'Check Redis connectivity and that the Redis user may SUBSCRIBE to the channel.',
		sources: ['src/redis/crdt.js'], anchor: 'extensions-err-crdt-subscribe'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.SMOOTH_SUBSCRIBE,
		event: 'redis.smooth.subscribe.failed', component: 'runtime.redis.smooth', severity: 'error',
		problemPrefix: 'The smooth relay could not subscribe to its channel.',
		cause: 'SUBSCRIBE on the dedicated connection was rejected: the Redis user may not subscribe to the channel (NOPERM), or the connection failed while subscribing.',
		consequence: 'Relay commands, broadcasts and sync replies from other instances do not reach this instance until a subscribe succeeds. Reported once per failure streak; an onError option, when set, still sees every failure.',
		automaticRecovery: 'The connection is closed. While handlers are registered, a fresh one subscribes after a pause that grows from one to five seconds; otherwise the next relay does it. A subscribe that succeeds re-arms this report.',
		nextAction: 'Check Redis connectivity and that the Redis user may SUBSCRIBE to the channel.',
		sources: ['src/redis/smooth-cluster.js'], anchor: 'extensions-err-smooth-subscribe'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.TOPIC_BROADCAST_SUBSCRIBE,
		event: 'redis.topic-broadcast.subscribe.failed', component: 'runtime.redis.topic-broadcast', severity: 'error',
		problemPrefix: 'The topic broadcast could not subscribe to its channel.',
		cause: 'SUBSCRIBE on the dedicated connection was rejected: the Redis user may not subscribe to the channel (NOPERM), or the connection failed while subscribing.',
		consequence: 'Broadcasts and requests from other instances do not reach this instance until a subscribe succeeds. Reported once per failure streak; an onError option, when set, still sees every failure.',
		automaticRecovery: 'The connection is closed. While a request handler is registered, a fresh one subscribes after a pause that grows from one to five seconds; otherwise the next broadcast does it. A subscribe that succeeds re-arms this report.',
		nextAction: 'Check Redis connectivity and that the Redis user may SUBSCRIBE to the channel.',
		sources: ['src/redis/topic-broadcast.js'], anchor: 'extensions-err-topic-broadcast-subscribe'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.CURSOR_SUBSCRIBE,
		event: 'redis.cursor.subscribe.failed', component: 'runtime.redis.cursor', severity: 'error',
		problemPrefix: 'The cursor relay could not subscribe to its channel.',
		cause: 'SUBSCRIBE on the dedicated connection was rejected: the Redis user may not subscribe to the channel (NOPERM), or the connection failed while subscribing.',
		consequence: 'Cursor positions from other instances do not reach this instance until a subscribe succeeds. Reported once per failure streak.',
		automaticRecovery: 'The connection is closed and a fresh one subscribes on the next cursor update, attach or `__cursor:` subscribe, and on a retry that backs off from one to thirty seconds while a connection on this instance uses the cursor; a subscribe that succeeds re-arms this report.',
		nextAction: 'Check Redis connectivity and that the Redis user may SUBSCRIBE to the channel.',
		sources: ['src/redis/cursor/redis-io.js'], anchor: 'extensions-err-cursor-subscribe'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.REDIS_AUTH_PASSWORDLESS_DEFAULT,
		event: 'redis.auth.passwordless-default', component: 'runtime.redis.client', severity: 'error',
		problemPrefix: 'Redis refused password-only authentication because the default user has no password.',
		cause: 'The client supplied a password without an ACL username, but the server reported that its default user has no password.',
		consequence: 'The socket closes and waiting commands reject with ConnectionError before being sent.',
		automaticRecovery: 'Each new socket authenticates before sending further commands. The diagnostic is emitted once per connection failure streak.',
		nextAction: 'Configure matching Redis ACL credentials. For an intentionally passwordless development server, remove the password from the client configuration.',
		sources: ['src/shared/redis-connection.js'], anchor: 'extensions-err-redis-auth-passwordless-default'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.POSTGRES_NOTIFY_CONNECTION,
		event: 'postgres.notify.connection.failed', component: 'runtime.postgres.notify', severity: 'error',
		problemPrefix: 'The Postgres LISTEN connection of a NOTIFY bridge reported an error and was closed.',
		cause: 'The dedicated LISTEN connection emitted an error: the server went away, restarted, or dropped the connection.',
		consequence: 'Notifications on the channel attribute are missed until the bridge listens again; Postgres does not queue them for a closed listener.',
		automaticRecovery: 'With autoReconnect the bridge reconnects after reconnectInterval; in advisory mode the next poll re-establishes the listener. Once listening again, one info diagnostic records how long the connection was away.',
		nextAction: 'Check Postgres availability. Notifications sent while the listener was down are lost, so a consumer that needs them must resynchronise from the table.',
		sources: ['src/postgres/notify.js'], anchor: 'extensions-err-postgres-notify-connection'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.POSTGRES_NOTIFY_START_WAITING,
		event: 'postgres.notify.start.waiting', component: 'runtime.postgres.notify', severity: 'error',
		problemPrefix: 'PostgreSQL does not answer, so the start of a NOTIFY bridge waits for it.',
		cause: 'The application awaits activate() in init, and nothing answers at the database address: PostgreSQL is still starting, or the address is wrong.',
		consequence: 'The call stays pending, and with it the rest of init. The server already answers requests that do not need the database; its readiness check says 503. Reported once for each start.',
		automaticRecovery: 'The bridge tries again after reconnectInterval. One info diagnostic says when it listens. A refusal, such as a wrong password or a missing database, ends the wait and rejects the call.',
		nextAction: 'Start PostgreSQL, or correct the address. The error attribute says why the connection failed.',
		sources: ['src/postgres/notify.js'], anchor: 'extensions-err-postgres-notify-start-waiting'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.POSTGRES_NOTIFY_GAP_TOPICS,
		event: 'postgres.notify.gap-topics.failed', component: 'runtime.postgres.notify', severity: 'error',
		problemPrefix: 'The Postgres NOTIFY bridge could not load its recovery topics.',
		cause: 'The gapTopics provider failed or did not return an array on five consecutive attempts.',
		consequence: 'Views on the affected topics have not received a delivery-gap notice for this recovery round.',
		automaticRecovery: 'The bridge retries with a backoff capped at thirty seconds while it is listening. It publishes the notices once the provider returns a topic list.',
		nextAction: 'Check the gapTopics provider and its dependencies. Use a static catalog if the channel affects a fixed set of topics.',
		sources: ['src/postgres/_notify-gaps.js'], anchor: 'extensions-err-postgres-notify-gap-topics'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.POSTGRES_TASKS_WORKER_FILE,
		event: 'postgres.tasks.worker-file.missing', component: 'runtime.postgres.tasks', severity: 'warn',
		problemPrefix: 'A task worker file does not exist; every run of the task fails until it does.',
		cause: 'register() got a worker path without a file behind it. A server build does not include a file named by new URL(..., import.meta.url), and a path from the working directory depends on where the server was started. The attributes name the task and the path.',
		consequence: 'Runs of the task fail with ERR_MODULE_NOT_FOUND. Reported once per register() call; registration itself succeeds.',
		automaticRecovery: 'The file is loaded when a run needs a new thread, so a file added after registration is used.',
		nextAction: 'Deploy the worker file and start the server from the project directory, as shown for worker threads on the tasks page. During a build you can ignore this if a later step creates the file.',
		sources: ['src/postgres/_tasks-worker-pool.js'], anchor: 'extensions-err-postgres-tasks-worker-file'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.FORGET_USER_ID_INVALID,
		event: 'erasure.forget-user-id.invalid', component: 'runtime.erasure', severity: 'warn',
		problemPrefix: 'A forgetUserId extractor returned a value that is not a string, finite number, bigint, null or undefined; the record was not attributed to a user.',
		cause: 'The configured forgetUserId extractor returned an unsupported value such as an object, array, boolean, NaN or Infinity. The store attribute names the store; the returned value is omitted.',
		consequence: 'The record is treated as unattributed (in the Redis session store, the write is rejected instead), so live.forget cannot erase it. Reported once per store instance.',
		automaticRecovery: 'None for already-stored records; fixing the extractor attributes future writes and scans.',
		nextAction: 'Return a non-empty string, finite number or bigint for user-owned records, or null, undefined or an empty string for unattributed records.',
		sources: ['src/shared/forget-identity.js'], anchor: 'extensions-err-forget-user-id-invalid'
	}),
	direct({
		id: EXTENSIONS_ERROR_IDS.SINK_FAILED,
		event: 'operational.sink.failed', component: 'runtime.observability', severity: 'error',
		problemPrefix: 'The configured operational event sink failed; console fallback was restored for this event.',
		cause: 'The sink installed through setOperationalEventSink threw or returned a rejected promise for one record.',
		consequence: 'That record was written to console instead; the sink stays installed and receives the next record.',
		automaticRecovery: 'Per record: console fallback. The sink is not removed.',
		nextAction: 'Fix the sink named by the originalSource and originalEvent attributes; a sink should never throw.',
		sources: ['src/shared/diagnostic.js'], anchor: 'extensions-err-sink-failed'
	}),
	definition({
		id: EXTENSIONS_ERROR_IDS.INVARIANT,
		event: 'invariant.violated', component: 'runtime.assertion', emission: 'head',
		messagePrefix: HEAD + 'runtime.assertion event=invariant.violated severity=',
		cause: 'A framework-internal assertion failed. For assert and fatal the message is the assertion category; for devAssert it is the text the call site passed. The severity is chosen by the call site, so both vary.',
		consequence: 'Depends on the tier. A soft violation is counted and logged; at the fatal tier the worker is scheduled to exit with status 78 and the supervisor replaces it. A development-only assertion is logged and never counted.',
		automaticRecovery: 'None for the condition itself. A fatal-tier violation exits the worker, which is replacement rather than recovery.',
		nextAction: 'Read the severity first, because it selects the tier, then the category and context attributes. These are library-internal invariants, so a violation is an extensions defect rather than an application misconfiguration; report it with both attributes.',
		sources: ['src/shared/assert.js'], anchor: 'extensions-err-invariant'
	}),
	consoleLine({
		id: EXTENSIONS_ERROR_IDS.DIAGNOSTIC_RECORD_SHAPE,
		event: 'observability.diagnostic.record-shape', severity: 'error',
		messagePrefix: '[extensions] operational event dropped, invalid record shape',
		cause: 'Something emitted an operational diagnostic the runtime could not build a record from: a malformed event name, an unknown severity or data class, or a bad timestamp. An unserializable attribute is a quieter failure handled by the renderer, which prints the envelope with the attributes stripped.',
		consequence: 'That diagnostic is dropped: it reaches neither the configured sink nor the log. Everything else keeps emitting normally.',
		automaticRecovery: 'None for the dropped record. Telemetry never throws, so the emitting path continued as if it had been reported.',
		nextAction: 'Read the event name printed with this line and fix the emitter; if it is application code calling the diagnostic surface, check the record against the documented shape.',
		sources: ['src/shared/diagnostic.js'], anchor: 'extensions-err-diagnostic-record-shape'
	}),
	consoleLine({
		id: EXTENSIONS_ERROR_IDS.DIAGNOSTIC_RENDER_COLLAPSE,
		event: 'observability.diagnostic.render-collapse', severity: 'error',
		messagePrefix: '[extensions] diagnostic render failed: ',
		cause: 'Formatting the record failed twice: once with its attributes and once with them stripped, which means the process JSON serializer itself is failing.',
		consequence: 'The event is lost; only this line and the event name reach the console.',
		automaticRecovery: 'None.',
		nextAction: 'Treat the process as unhealthy; a serializer that cannot render an envelope of strings is a runtime fault, not an application one.',
		sources: ['src/shared/diagnostic.js'], anchor: 'extensions-err-diagnostic-render-collapse'
	}),
	consoleLine({
		id: EXTENSIONS_ERROR_IDS.DIAGNOSTIC_CONSOLE_WRITE,
		event: 'observability.diagnostic.console-write', severity: 'error',
		messagePrefix: '[extensions] diagnostic rendered but the console refused it: ',
		cause: 'The record rendered, but the console method chosen for its severity threw: a host replaced the console or the write end of its transport is gone.',
		consequence: 'The rendered line was not written; this notice goes through console.error because that is a different method in every case but one.',
		automaticRecovery: 'None.',
		nextAction: 'Check what replaced or wrapped the console in this process.',
		sources: ['src/shared/diagnostic.js'], anchor: 'extensions-err-diagnostic-console-write'
	}),
	consoleLine({
		id: EXTENSIONS_ERROR_IDS.DIAGNOSTIC_SINK_NOTICE,
		event: 'observability.diagnostic.sink-notice', severity: 'error',
		messagePrefix: '[extensions] operational sink failed and its failure notice could not be built: ',
		cause: 'A sink failed, the original record was printed to console, and then building the sink-failure notice itself threw, usually because the injected clock is broken.',
		consequence: 'The original event was already written; only the notice about the sink is missing.',
		automaticRecovery: 'None.',
		nextAction: 'Fix the sink, then check the runtime clock injection if this line keeps appearing.',
		sources: ['src/shared/diagnostic.js'], anchor: 'extensions-err-diagnostic-sink-notice'
	})
]);

const ERROR_BY_ID = new Map(EXTENSIONS_ERROR_REGISTRY.map((entry) => [entry.id, entry]));

export function extensionsErrorDefinition(id) {
	const entry = ERROR_BY_ID.get(id);
	if (!entry) throw new TypeError('Unknown extensions error id: ' + id);
	return entry;
}

export function extensionsErrorHelpSuffix(id) {
	const entry = extensionsErrorDefinition(id);
	// A console cannot resolve a repo-relative path; entries that carry an
	// absolute link render it instead of the packaged doc route.
	return ' [' + entry.id + '] See: ' + (entry.link ?? entry.help);
}

/**
 * The message of a thrown failure: the registry prefix, the call-site detail,
 * the stable ID tag, and an absolute help link.
 */
export function extensionsError(id, detail = '') {
	const entry = extensionsErrorDefinition(id);
	if (entry.emission !== 'thrown') throw new TypeError('Extensions error id is not a thrown failure: ' + id);
	return entry.messagePrefix + detail + extensionsErrorHelpSuffix(id);
}

/**
 * The full text of a console-emitted failure line: the registry prefix, the
 * call-site detail, and the stable ID tag. Printing through the registry keeps
 * the emitted line and the indexed prefix the same bytes. No help route is
 * appended: a console cannot resolve one, and the stable ID finds the entry.
 */
export function extensionsConsoleLine(id, detail = '') {
	const entry = extensionsErrorDefinition(id);
	if (entry.emission !== 'console') throw new TypeError('Extensions error id is not console-emitted: ' + id);
	return entry.messagePrefix + detail + ' [' + entry.id + ']' + (entry.link ? ' See: ' + entry.link : '');
}
