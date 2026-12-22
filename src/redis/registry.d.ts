import type { Platform, WebSocket } from '#adapter';
import type { RedisClient, RedisClusterClient } from './index.js';
import type { MetricsRegistry } from '../prometheus/index.js';
import type { CircuitBreaker } from '../shared/breaker.js';
import type { ForgetIdentity } from '../shared/forget-identity.js';

export type { ForgetIdentity };

export interface RegistryOptions {
	/**
	 * Extract the user identity from a WebSocket. Return `null` /
	 * `undefined` for anonymous connections; the registry skips them.
	 * A finite number or bigint is registered as its text, so the target of
	 * user 42 is `'42'`. Any other value registers nothing and is reported
	 * once as `EXTENSIONS-ERR-REGISTRY-ID-INVALID`.
	 * User ids are global: `tenantId` does not partition this registry.
	 */
	identify(ws: WebSocket<any>): string | number | bigint | null | undefined;

	/** Mutually exclusive with `identify`; see `QualifiedRegistryOptions`. */
	identifyIdentity?: never;

	/**
	 * Opt-in: extract an app session id from a WebSocket so
	 * `requestSession(sessionId, ...)` can route to whichever instance
	 * currently owns that session, cluster-wide. Independent of `identify`
	 * - a connection may carry a userId, a session, both, or neither.
	 * Return `null` / `undefined` to skip a given connection. Numbers and
	 * other values count as in `identify`.
	 *
	 * Omit the option entirely to disable session tracking: no `regsess:`
	 * keys are written, the heartbeat does no extra work, and the userId
	 * path is byte-identical to a registry that never knew about sessions.
	 */
	sessionIdentify?(ws: WebSocket<any>): string | number | bigint | null | undefined;

	/**
	 * Extract per-user attributes captured at registration time. Used by
	 * `sendTo(criteria, ...)` for tenant- / role- / cohort-scoped
	 * broadcasts. Shallow values only - string, number, boolean.
	 * Numbers and booleans round-trip via `String()` for index-key
	 * consistency. Compound queries (regex, array containment, nested
	 * objects) are deliberately out of scope. Own keys, including `__proto__`,
	 * `constructor` and `prototype`, are ordinary attributes; inherited keys
	 * are ignored.
	 *
	 * Required for `sendTo(...)` - callers using only `request`,
	 * `send`, and `sendCoalesced` can omit it; the events channel and
	 * secondary index are skipped when no `attributes` is provided.
	 */
	attributes?(ws: WebSocket<any>): Record<string, string | number | boolean> | null | undefined;

	/**
	 * Prefix prepended to all registry keys and channels. Stacks with
	 * the underlying client's `keyPrefix`.
	 * @default ''
	 */
	keyPrefix?: string;

	/**
	 * Expiry in seconds. If you set `heartbeat` too, allow at least three
	 * heartbeats. If only `heartbeat` is set and 90 s does not fit, it is three
	 * heartbeats. The default covers three intervals with no margin for a
	 * delayed third refresh.
	 * @default 90
	 */
	ttlSeconds?: number;

	/**
	 * Refresh interval in ms, shorter than `ttlSeconds`. If only `ttlSeconds` is
	 * set and 30 s does not fit, it is a third of it. Each tick `EXPIRE`s every locally-owned
	 * entry back to `ttlSeconds` and rechecks remote attribute-cache entries last
	 * confirmed more than `ttlSeconds` seconds ago. `sendTo` keeps using an entry
	 * during that check and while Redis reads fail. Once a read finds the user's
	 * row gone, the entry is removed. Remote attributes can therefore stay in
	 * memory for as long as Redis is unreachable.
	 * @default 30000
	 */
	heartbeat?: number;

	/**
	 * Default timeout for `request(...)` calls.
	 * @default 5000
	 */
	requestTimeoutMs?: number;

	/**
	 * Reject inbound bus envelopes larger than this many bytes BEFORE
	 * `JSON.parse` runs, and refuse to publish an outbound envelope past the
	 * same bound - every peer would drop it on receipt.
	 * @default 1048576
	 */
	maxEnvelopeBytes?: number;

	/**
	 * Gates lookups, heartbeats, index refreshes and erasure.
	 * Registrations (`hooks.open`), disconnect cleanup and replies bypass the breaker without a verdict;
	 * `sendTo` and post-lookup deliveries still send while open and report outcomes only when admitted.
	 */
	breaker?: CircuitBreaker;
	metrics?: MetricsRegistry;
}

/**
 * Tenant-qualified registry options. `identifyIdentity` replaces `identify`
 * (configuring both throws): every connection is keyed by the exact
 * `{ tenantId, userId }` it returns, and `lookup`, `request`, `send` and
 * `sendCoalesced` take that identity object instead of a user id string.
 * Rows, events and push envelopes use the versioned `identity:v1:`
 * namespace and channels, which registries created with `identify` neither
 * read nor write. A throwing or malformed extractor registers nothing.
 */
export type QualifiedRegistryOptions = Omit<RegistryOptions, 'identify' | 'identifyIdentity'> & {
	identify?: never;
	identifyIdentity(ws: WebSocket<any>): ForgetIdentity | null | undefined;
};

/**
 * Stored registry entry. Most-recent-connection-wins; a second device
 * replaces the first.
 */
export interface RegistryEntry {
	instanceId: string;
	sessionId: string;
	ts: number;
	/** Null-prototype record of captured own scalar attributes. Empty when none were configured. */
	attrs: Record<string, string>;
}

/**
 * `Target` is the user target type: a user id string for a registry created
 * with `identify`, a `ForgetIdentity` for one created with `identifyIdentity`.
 */
export interface ConnectionRegistry<Target = string> {
	/** Stable id for this instance, also the name of its push channel. */
	readonly instanceId: string;

	/**
	 * Resolve a userId (an identity in qualified mode) to its current owning
	 * instance. `null` means that there is no live entry in Redis, or that it
	 * could not be read (Redis did not answer or the circuit breaker is open),
	 * so `null` alone does not prove that the user is offline.
	 */
	lookup(userId: Target): Promise<RegistryEntry | null>;

	/**
	 * Right-to-erasure: delete a user's connection entry (conns:{userId})
	 * unconditionally, clear this instance's in-memory maps, and broadcast a
	 * forget event so every replica drops the user. Both modes reject with
	 * `ERASURE_INCOMPLETE` if deletion or the announcement fails. The
	 * `removed` count includes confirmed deletions. With `identify` it is
	 * keyed by raw userId, so `tenantId` is accepted for the uniform store
	 * contract but does not scope. With `identifyIdentity` it removes exactly
	 * `(tenantId, userId)` (`null` is only the untenanted scope) and rejects
	 * with `code: 'ERASURE_INCOMPLETE'`, `erasureIncomplete: true` and the
	 * committed `removed` count when the row cannot be removed, or with
	 * `legacyResidue: true` while a `conns:` row written by `identify` for
	 * the same raw user id still exists.
	 * Returns durable rows removed (0 or 1).
	 */
	purgeUser(tenantId: string | null, userId: string): Promise<number>;

	/**
	 * Resolve an app session id to its current owning instance. `null` means
	 * no live entry or an entry that could not be read, as in `lookup`. Only
	 * meaningful when the registry was created with a `sessionIdentify` option.
	 */
	lookupSession(sessionId: string): Promise<{ instanceId: string; ts: number } | null>;

	/**
	 * Cluster-routed request/reply. Looks up the owning instance, forwards
	 * the request envelope on the per-instance push channel, and resolves
	 * with the reply when the owning instance answers via the origin's own
	 * push channel. Requests from one instance reach the user in the order
	 * they were sent, with the exceptions named at `sendCoalesced`.
	 *
	 * Self-targeting (the origin instance owns the user) short-circuits to
	 * a local `platform.request(ws, ...)` without round-tripping Redis.
	 *
	 * Rejects on:
	 *  - the target user being offline (no entry in Redis), with the code
	 *    `REGISTRY_TARGET_OFFLINE`
	 *  - the entry not being readable while this instance holds no socket of
	 *    the user, with the code `REGISTRY_LOOKUP_FAILED` and the Redis error
	 *    or `CircuitBrokenError` as `cause`. The user may be connected
	 *    elsewhere, so ask again instead of treating the user as offline
	 *  - the request timing out (`timeoutMs` exceeded waiting for reply)
	 *  - the owning instance reporting a handler error
	 *
	 * @example
	 * ```js
	 * const reply = await registry.request('user-123', 'confirm-action', { op: 'delete' }, {
	 *   timeoutMs: 5000
	 * });
	 * if (reply.confirmed) await actuallyDelete();
	 * ```
	 */
	request<TReply = unknown>(
		target: Target,
		event: string,
		data?: unknown,
		options?: { timeoutMs?: number }
	): Promise<TReply>;

	/**
	 * Cluster-routed request/reply keyed by an app session id - the
	 * resume-aware counterpart of `request(userId, ...)`. Looks up which
	 * instance owns the session, short-circuits to a local
	 * `platform.request` when that is this instance, else forwards a
	 * `request-session` envelope on the owner's push channel and awaits
	 * the reply. Requests keep their order like `request`.
	 *
	 * Requires the registry to have been created with a `sessionIdentify`
	 * option; without it no session is ever recorded and every target
	 * reports offline.
	 *
	 * Rejects on the session being offline, its entry not being readable, the
	 * request timing out, or the owning instance reporting a handler error -
	 * same codes as `request`.
	 *
	 * @example
	 * ```js
	 * const reply = await registry.requestSession('sess-abc', 'confirm', { op: 'delete' });
	 * ```
	 */
	requestSession<TReply = unknown>(
		target: string,
		event: string,
		data?: unknown,
		options?: { timeoutMs?: number }
	): Promise<TReply>;

	/**
	 * Cluster-routed coalesce-by-key send. No reply path: routes to the
	 * owning instance, which calls `platform.sendCoalesced(ws, message)`
	 * locally. Per-`(connection, key)` replacement happens on the receiver
	 * side via the adapter's existing coalesce semantics: the value that
	 * arrives last wins.
	 *
	 * Self-targeting (the origin instance owns the user) short-circuits
	 * to a local `platform.sendCoalesced` with no Redis hop.
	 *
	 * Values sent by one instance arrive in the order they were sent, on a
	 * single Redis and on a Redis Cluster, so the newest one stays. The order
	 * can break while the user moves to another instance, or while the Cluster
	 * master that carries the messages fails or its slots change owner.
	 *
	 * When the entry of the user cannot be read, the message goes to a socket
	 * of the user on this instance. Without one it drops with
	 * `push_coalesced_total{result="error"}` and the call still resolves.
	 *
	 * Rejects when the encoded envelope exceeds `maxEnvelopeBytes` - every
	 * peer enforces the same bound on the way in, so publishing past it
	 * would reach nobody, and the sender is the only side that can report
	 * it. Await the call (or attach a `.catch`): an unhandled rejection
	 * terminates the worker under Node's default.
	 *
	 * @example
	 * ```js
	 * await registry.sendCoalesced('user-123', {
	 *   key: 'cursor:doc-7',
	 *   topic: 'doc:doc-7',
	 *   event: 'cursor',
	 *   data: { x: 410, y: 220 }
	 * });
	 * ```
	 */
	sendCoalesced(
		target: Target,
		message: { key: string; topic: string; event: string; data?: unknown }
	): Promise<void>;

	/**
	 * Cluster-routed counterpart to `platform.send(ws, topic, event, data)`.
	 * No reply path: routes to the owning instance, which calls
	 * `platform.send(ws, topic, event, data)` locally. Messages from one
	 * instance arrive in the order they were sent, with the exceptions named
	 * at `sendCoalesced`.
	 *
	 * Self-targeting (the origin instance owns the user) short-circuits
	 * to a local `platform.send` with no Redis hop.
	 *
	 * Edge cases:
	 *  - **Entry not readable:** delivers to a socket of the user on this
	 *    instance. Without one it drops with
	 *    `push_sends_total{result="error"}`.
	 *  - **User offline:** silently drops. Callers who want a status signal
	 *    should use `request(...)` instead.
	 *  - **Mid-flight migration:** sender's envelope lands on the old owner,
	 *    which no longer has the `ws`; drops with a
	 *    `push_sends_total{result="late"}` increment on the receiver side.
	 *  - **Payload past `maxEnvelopeBytes`:** rejects. Every peer enforces
	 *    the same bound inbound, so publishing past it would reach nobody,
	 *    and the sender is the only side that can report it. Await the call
	 *    (or attach a `.catch`): an unhandled rejection terminates the
	 *    worker under Node's default.
	 *
	 * @example
	 * ```js
	 * await registry.send('user-123', 'notifications', 'incoming', { id: 42 });
	 * ```
	 */
	send(target: Target, topic: string, event: string, data?: unknown): Promise<void>;

	/**
	 * Cluster-wide attribute-filtered broadcast. Resolves matching userIds
	 * via the local secondary index (built from the `attributes(ws)`
	 * option), groups them by their owning instance, and ships one
	 * envelope per owning instance on the existing per-instance push
	 * channel. Each receiver re-resolves its own local matches and calls
	 * `platform.send(ws, topic, event, data)` for each. Broadcasts from one
	 * instance keep their order like `send`.
	 *
	 * Match shape is shallow equality only: one literal value per
	 * attribute key, AND across keys. No regex, no array containment, no
	 * nested-object queries. The filter-function escape hatch from
	 * `platform.sendTo(filter, ...)` is deliberately not supported --
	 * functions don't serialize across instances.
	 *
	 * Eventual consistency: a user reconnecting on a different instance
	 * between the sender's index lookup and the receive can produce a
	 * single best-effort missed delivery while the events channel
	 * propagates the migration. Callers who need stronger guarantees
	 * should use `request(...)` per userId or fan out via topic
	 * subscribers.
	 *
	 * Throws when no `attributes` option was supplied at construction,
	 * when criteria is empty, or when topic / event are missing.
	 *
	 * Delivery to matches on THIS instance happens first and is not gated on
	 * the envelope encode - those sockets need no envelope, and on a
	 * single-instance deployment they are every recipient. A payload past
	 * `maxEnvelopeBytes` therefore throws AFTER the local matches were
	 * served, and the throw means "no peer was written to", not "nothing was
	 * delivered". Retrying with a smaller payload re-delivers to the local
	 * matches; the refusal is counted as `push_sendto_total{result="refused"}`.
	 *
	 * Resolves to the number of dispatched recipients: local sends that do not
	 * throw plus indexed users on owners whose Redis publish succeeds. Remote
	 * recipients are counted from the sender index, without acknowledgement;
	 * membership changes or disconnected peers can prevent delivery. Zero
	 * means no recipient was dispatched. `push_sendto_recipients_total` records
	 * the same count, including local sends before an envelope refusal.
	 *
	 * Until the first scan of Redis has filled the index, a call waits for it,
	 * at most 5 seconds. Later calls read no data from Redis.
	 *
	 * @example
	 * ```js
	 * registry.sendTo({ tenantId: 't42' }, 'announcements', 'created', payload);
	 * registry.sendTo({ tenantId: 't42', role: 'admin' }, 'audit', 'created', payload);
	 * ```
	 */
	sendTo(
		criteria: Record<string, string | number | boolean>,
		topic: string,
		event: string,
		data?: unknown
	): Promise<number>;

	/** Count of users registered to THIS instance (local view, scrape-time). */
	size(): number;

	hooks: {
		open(ws: WebSocket<any>, ctx: { platform: Platform }): Promise<void>;
		close(ws: WebSocket<any>, ctx: { platform: Platform }): Promise<void>;
	};

	/**
	 * Stop the heartbeat timer and Redis subscriber. Once shutdown starts,
	 * new requests and sends reject with `REGISTRY_DESTROYED`.
	 */
	destroy(): Promise<void>;
}

/**
 * Create a cluster-aware connection registry + push-with-reply primitive.
 *
 * Pairs with the adapter's `platform.request(ws, ...)`: that is single-
 * instance because it takes a local `ws`; this is the cluster-routed
 * counterpart.
 */
export function createConnectionRegistry(
	client: RedisClient | RedisClusterClient,
	options: RegistryOptions
): ConnectionRegistry;
export function createConnectionRegistry(
	client: RedisClient | RedisClusterClient,
	options: QualifiedRegistryOptions
): ConnectionRegistry<ForgetIdentity>;
