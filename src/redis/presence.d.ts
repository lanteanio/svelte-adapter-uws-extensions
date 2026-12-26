import type { Platform, WebSocket } from '#adapter';
import type { RedisClient, RedisClusterClient } from './index.js';
import type { MetricsRegistry } from '../prometheus/index.js';
import type { CircuitBreaker } from '../shared/breaker.js';

export interface RedisPresenceOptions {
	/** Maximum serialized bytes in one update. Oversized updates are dropped. @default 8192 */
	maxFieldsBytes?: number;
	/** Cumulative per-user field bytes, including serialized names and framing. @default 65536 */
	maxTotalFieldsBytes?: number;
	/** Maximum presence topics per connection; excess joins are ignored. @default 100 */
	maxTopicsPerConnection?: number;
	/** Maximum live participant connections plus held roster entries on this instance. The oldest hold is released first, then the oldest connection. The independent Redis tracker limit is 10000000 live connections. @default 1000000 */
	maxConnections?: number;
	/** In-memory-only room-roster eviction policy. Redis ignores a positive integer and warns once. Invalid values throw at construction. */
	maxTopics?: number;
	/** Minimum diff batching interval in ms; zero uses the next timer turn. @default 16 */
	topicThrottle?: number;
	/**
	 * Milliseconds a member whose last connection on this instance dropped
	 * stays in the roster before its `leave` goes out. A drop writes a
	 * TTL-keyed Redis grace lease (`grace:<owner>` plus a colocated witness
	 * hash `presence:grace:{topic}:{userKey}`) that expires on Redis at
	 * `grace` ms without heartbeat renewal, even if the disconnecting worker
	 * restarts. A connection that joins the topic under the same presence key
	 * inside that window takes the entry back with no leave or join diff, on
	 * this instance or on any other, and retires the held lease atomically so
	 * a subsequent intentional leave broadcasts immediately cluster-wide.
	 * While held, the member still appears in snapshots, `list()`, `count()`
	 * and the holding worker's heartbeats, which carry it without renewing
	 * its Redis TTL.
	 *
	 * Pass the whole close context to `hooks.close`. The adapter's
	 * `mayHoldAfterClose` decides which closes are held, including 1013 with
	 * the runtime's recovery flag. An adapter without that export gets 1000,
	 * 1001, 1005, 1006, 1011, 1012 and 1014. Explicit leave, unsubscribe,
	 * revocation, missing close metadata and anonymous connections leave
	 * immediately and retire any held leases for that user. Erasure deletes
	 * any held leases and witnesses for the user.
	 *
	 * @default 0
	 */
	grace?: number;
	/**
	 * Field in the selected data that identifies a user, for multi-tab dedup:
	 * connections whose value matches count as one presence entry. If the
	 * field is missing from the data, each connection receives an opaque
	 * generated key unique per tracker instance.
	 *
	 * The resolved key is the roster property name in every frame and in
	 * Redis, so the default `select` refuses a credential-shaped or transport
	 * name here (`key: 'sessionId'`, `key: 'email'`): it warns at construction
	 * and each connection gets its own entry. A well-formed key starting with
	 * `__conn:` is escaped as `__conn:user:<key>` so it can never collide with
	 * a generated connection key. A key with an unpaired surrogate uses
	 * `__conn:json:` plus the base64url of its JSON string. The selected ID
	 * and the argument to `purgeUser` retain the original value.
	 * Use a non-secret identifier for deduplication or pass an explicit
	 * `select` that returns the field.
	 * @default 'id'
	 */
	key?: string;
	/**
	 * Extract the public roster data from a connection's userData. Only the
	 * returned fields are broadcast to peers and stored in Redis.
	 *
	 * By default only the {@link RedisPresenceOptions.key} field is copied, and
	 * only when its name is safe and its value is a string or finite number.
	 * Names, avatars, profiles, transport metadata and every other field need
	 * an explicit `select`. An explicit `select` is the application's own
	 * policy and its result is used as-is, so make it an allowlist such as
	 * `select: (ud) => ({ id: ud.id, name: ud.name })`. Only top-level
	 * `__`-prefixed, `constructor` and `prototype` names are dropped from it,
	 * as the cross-instance relay and the read-back from Redis drop them. It
	 * must return a JSON-serializable plain object. `join()` throws a
	 * `TypeError` for an array or other non-object result, or a projection
	 * serialized as a scalar or array.
	 * @default the `key` field only
	 */
	select?: (userData: any) => Record<string, any>;
	/**
	 * Background local presence consistency audit interval in ms. Set 0 to
	 * disable the auditor entirely.
	 * @default 5000
	 */
	consistencyAuditIntervalMs?: number;
	/**
	 * Heartbeat interval in ms (refresh TTL). Must be shorter than `ttlSeconds`.
	 * If only `ttlSeconds` is set and 30 s does not fit, it is a third of it.
	 * @default 30000
	 */
	heartbeat?: number;
	/**
	 * TTL in seconds for presence hash entries. If you set `heartbeat` too, allow
	 * three heartbeats. If only `heartbeat` is set and 90 s does not fit, it is
	 * three heartbeats.
	 * @default 90
	 */
	ttlSeconds?: number;
	/**
	 * Subscribe to `__keyevent@*__:del` so a topic's local subscribers
	 * receive an empty `state` event the moment its presence hash is
	 * removed, which the server does when the hash's last field TTL lapses
	 * (no instance is presenting anyone on the topic any more). Catches the
	 * instance-died scenario where a sync-only observer would otherwise show
	 * stale data.
	 *
	 * Requires `CONFIG SET notify-keyspace-events Eg` (or any flagset
	 * including `E` and `g`) on every Redis master. Redis accepts the
	 * subscription whether or not notifications are enabled, so the tracker
	 * reads the setting when it subscribes and reports flags that cannot
	 * deliver the deletion; a server that refuses CONFIG is not checked. A
	 * psubscribe that fails (an ACL refusal or a dropped connection) is
	 * reported and the rest of the tracker keeps working without the keyspace
	 * branch.
	 *
	 * @default false
	 */
	keyspaceNotifications?: boolean;
	/**
	 * Byte ceiling for a single cross-instance presence envelope. Every peer
	 * enforces the same bound on the way in, so an envelope past it would
	 * fan out locally and to nobody else - which reads as a partial roster
	 * rather than as an error. Oversized relays are dropped with a warning
	 * instead of being published.
	 */
	maxEnvelopeBytes?: number;
	/**
	 * Field names a client may write through a wire `presence-update` frame.
	 *
	 * Unset (the default), a client frame writes no field at all. Set it to
	 * accept exactly the listed names. Every listed name is one any client on
	 * the topic can write for itself, so listing a reserved name such as `role`
	 * lets clients set their own role. `select` is read when a connection joins
	 * a topic; a server-owned value that changes during a session goes under an
	 * unreserved name of its own, written with `update()` while this is unset.
	 * Prototype and `__`-prefixed names are always taken out of the list.
	 *
	 * Direct server calls to {@link RedisPresenceTracker.update} keep the
	 * reserved-name guard while this is unset. Once it is set, the same list is
	 * also the whole rule for direct calls: a server call then writes only
	 * listed names, and an empty list lets nothing through.
	 *
	 * @example
	 * ```js
	 * const presence = createPresence(redis, { clientUpdateFields: ['typing', 'selection'] });
	 * ```
	 *
	 * @default undefined // wire presence-update frames write nothing
	 */
	clientUpdateFields?: string[];
	/**
	 * Dynamic field names (set via `update()`) that are broadcast live but
	 * NEVER persisted to Redis and NEVER included in the `state` snapshot or
	 * the heartbeat roster. A (re)joining or swept-then-readded client never
	 * inherits a possibly-stale transient value (e.g. a disconnected typer
	 * leaves no stuck indicator). Durable `update()` fields not listed here
	 * persist and ride the snapshot. Matches the bundled in-memory presence
	 * plugin. Default: none (every `update()` field is durable).
	 */
	transient?: string[];
	/**
	 * Guard for many sockets that died without presence getting their close
	 * (on by default). When one heartbeat tick finds `threshold` (default
	 * 15%) or more of this instance's tracked sockets dead - and at least
	 * `minPopulation` (default 8) sockets are tracked, so a small population
	 * cannot read as a ratio - those evictions are HELD (cluster TTLs kept
	 * refreshed, no leave broadcast) for up to `holdMaxMs` (default 90000).
	 * A held socket whose user never reconnects is evicted when its hold
	 * expires. While any are held, sockets that die later are held as well.
	 * Otherwise dead sockets below the threshold are evicted immediately.
	 * `onChange(active, { held, total })` fires on activation and release.
	 * Set `false` to always evict immediately.
	 *
	 * A connection whose close reaches `hooks.close` never gets here, however
	 * many close at once: `grace` decides how long its user stays.
	 * @default true
	 */
	selfPreservation?: boolean | {
		threshold?: number;
		minPopulation?: number;
		holdMaxMs?: number;
		onChange?: (active: boolean, info: { held: number; total: number }) => void;
	};
	/**
	 * Rate limit for client-initiated wire `presence-snapshot` requests.
	 * Combines a per-`(ws, topic)` cooldown (default `250` ms) with a
	 * burst-capable per-socket token bucket (default burst `240`, refill
	 * `40`/sec) so a reconnect across many rooms passes immediately.
	 * Requests inside the cooldown share one later refresh, and a flood
	 * waits in a bounded queue instead of reaching Redis.
	 * A wire subscribe to `__presence:<topic>` counts as such a request.
	 * Set `false` to disable.
	 *
	 * Joins through `hooks.subscribe` have a second budget with the same
	 * settings, whose burst is at least `maxTopicsPerConnection`. A client that
	 * leaves a topic and joins it again within the cooldown joins when the
	 * cooldown ends.
	 * @default { cooldownMs: 250, burst: 240, refillPerSec: 40 }
	 */
	snapshotRateLimit?: boolean | {
		cooldownMs?: number;
		burst?: number;
		refillPerSec?: number;
	};
	/**
	 * Binary wire transport for presence frames, as in the adapter's presence
	 * plugin: a client that advertised `presence.protocol:1` receives compact
	 * `0x03` frames and every other client the identical JSON frames. Set
	 * `false` to force JSON for every client.
	 *
	 * @default true
	 */
	binary?: boolean;
	/** Prometheus metrics registry. */
	metrics?: MetricsRegistry;
	/** Circuit breaker instance. */
	breaker?: CircuitBreaker;
}

/**
 * Wire shape clients see on `__presence:{topic}`. Mirrors the adapter's
 * bundled `createPresence` plugin so a single client decoder works for
 * both single-instance and cluster deployments.
 */
export type PresenceWireEvent =
	| { event: 'state'; data: Record<string, Record<string, any>> }
	| { event: 'diff'; data: { joins: Record<string, Record<string, any>>; leaves: Record<string, Record<string, any>>; updates?: Record<string, Record<string, any>> } }
	| { event: 'heartbeat'; data: Record<string, Record<string, any>> };

export interface PresenceMetricsSnapshot {
	/** Sum of unique-users-per-topic across all topics this instance is locally tracking. */
	totalOnline: number;
	/**
	 * Duration of the most recent heartbeat tick in milliseconds, including Redis
	 * completion. While a refresh from an earlier tick is still outstanding on
	 * some Redis owner, the age of the oldest such refresh.
	 */
	heartbeatLatencyMs: number;
	/** Cumulative count of stale fields removed by the heartbeat-driven cleanup script since startup. */
	staleCleanedTotal: number;
}

/**
 * Thrown by `join()` when the websocket closes during an async gap before
 * the join can commit. Server-side state is fully rolled back before the
 * throw. Catch on `err.code === 'WS_CLOSED'` rather than the class - the
 * same code is shared with `cursor.attach` and any future RPC-shaped
 * operation in this package.
 */
export class WsClosedError extends Error {
	static [Symbol.hasInstance](value: unknown): boolean;
	name: 'WsClosedError';
	code: 'WS_CLOSED';
	operation: string;
	topic: string;
}

export interface RedisPresenceTracker {
	/**
	 * Add a connection to a topic's presence.
	 * Ignores `__`-prefixed topics. Idempotent: a call made while an earlier
	 * one is still waiting for Redis settles with it. A subscription refused on an
	 * open connection rolls back server state and resolves without joining.
	 * `presence_joins_aborted_total` records `rate_limited` at the subscription
	 * cap and `subscription_refused` for other open-socket refusals.
	 *
	 * @throws {TypeError} Topic contains quotes, backslashes, or control
	 *   characters. The returned promise rejects before any state, Redis
	 *   command or subscription is created.
	 * @throws {WsClosedError} (`err.code === 'WS_CLOSED'`) if the websocket
	 *   closes during one of the internal async gaps (subscribe, Redis eval,
	 *   snapshot fetch, ws.subscribe). Server state is rolled back before
	 *   the throw; callers do not need to compensate.
	 */
	join(ws: WebSocket<any>, topic: string, platform: Platform): Promise<void>;

	/**
	 * Leave the participant role for one topic, or stop observing if the
	 * connection only watches it. Omit the topic to release both roles and
	 * cancel all pending snapshots on the connection.
	 * Always immediate: the `grace` window applies through `hooks.close`,
	 * which reads the close context.
	 */
	leave(ws: WebSocket<any>, platform: Platform, topic?: string): Promise<void>;

	/** End a grace hold by roster key on this instance. An active connection or a missing hold returns false. */
	releaseHeld(topic: string, key: string): boolean;

	/**
	 * Send the current presence list and observe changes without joining.
	 *
	 * Sends nothing when `platform.checkSubscribe` refuses the topic, and
	 * nothing when the platform provides no `checkSubscribe` at all (this
	 * lane fails closed). A non-string topic, a `__`-prefixed topic, and a
	 * topic containing a double quote, a backslash or a control character
	 * send nothing without a check: presence tracks no such topic. Resolves
	 * `undefined` in every case. A subscribe wiring that must refuse the
	 * `__presence:*` subscribe itself returns the result of
	 * `hooks.subscribe`, which carries the denial reason.
	 */
	sync(ws: WebSocket<any>, topic: string, platform: Platform): Promise<void>;

	/**
	 * Set dynamic fields on the present user (typing, a selection range, a lock
	 * map) as a field-level delta: only fields whose value actually changed are
	 * merged into the user and broadcast in the next `diff` under
	 * `updates[key]`. Durable fields are persisted to Redis so a cross-instance
	 * `state` read includes them; fields named in the `transient` option are
	 * broadcast live but never persisted or snapshotted. The update applies to
	 * the user (per dedup key), so any of a multi-tab user's connections - on
	 * any instance - may call it. A connection not present on the topic is a
	 * silent no-op. While its join is on the way, the fields wait for it, as many
	 * as one update may hold. Values are compared as JSON snapshots. Object key order
	 * does not matter and an array always differs from an object. Fields
	 * omitted by JSON serialization leave the previous value in place.
	 *
	 * This method is the trusted server-side path. Server-reserved field names
	 * are stripped by default: the dedup key field, `id`, `userId`, `role`,
	 * `roles` and `userRole` in any case or separator spelling, `__`-prefixed,
	 * `constructor`, `prototype`, and credential-shaped, personal-data and
	 * transport names. Identity aliases lowercase and retain ASCII letters and
	 * digits; when the configured key has no such characters after lowercasing,
	 * only its exact spelling is reserved by that identity rule.
	 * Outside production the first refusal of each identity
	 * name logs a warning. The `clientUpdateFields` option replaces that guard
	 * with an explicit allowlist and independently gates wire
	 * `presence-update` frames. Dynamic fields relayed by another instance and
	 * read back from Redis get the same rule.
	 */
	update(ws: WebSocket<any>, topic: string, fields: Record<string, any>, platform: Platform): Promise<void>;

	/**
	 * Get the current presence list for a topic.
	 *
	 * Each entry is the value the `state` snapshot puts on the wire: the
	 * identity produced by `select` plus the durable `update()` fields, minus
	 * anything named in `transient`. An SSR render and the client's first
	 * WebSocket snapshot therefore agree. Returns copies.
	 */
	list(topic: string): Promise<Record<string, any>[]>;

	/** Get the number of unique users present on a topic. */
	count(topic: string): Promise<number>;

	/**
	 * Right-to-erasure: remove a user from every presence topic across the
	 * cluster. Each topic's rows are deleted and the leave is published in one
	 * atomic step.
	 * Matches the configured selected key against userId, including any
	 * reserved-prefix escaping. Glob characters in userId are literal.
	 * Every worker stops tracking the user's local tabs from before the
	 * erasure, on the leave or, if it missed that, on its next heartbeat. A
	 * join that follows the erasure is a new membership and is kept.
	 * Returns the number of topics removed.
	 * Failed removals and leave announcements reject with `ERASURE_INCOMPLETE`
	 * and the confirmed count in `removed`.
	 * A tenant matches only `@t/<tenantId>/` topics; null matches only topics
	 * outside the tenant namespace. Rejects with `TypeError` when `tenantId` is
	 * neither `null` nor 1-64 characters of `[a-zA-Z0-9_.:-]`.
	 */
	purgeUser(tenantId: string | null, userId: string): Promise<number>;

	/**
	 * Snapshot of local presence health metrics. Synchronous; reads
	 * in-memory state only. The same numbers are exposed as Prometheus
	 * gauges (`presence_total_online`, `presence_heartbeat_latency_ms`)
	 * when a metrics registry is attached.
	 */
	metrics(): PresenceMetricsSnapshot;

	/**
	 * Live state of the self-preservation guard for dead sockets: whether the
	 * hold is active, since when (epoch ms), and how many dead sockets it
	 * is currently holding from eviction. Synchronous - safe to poll from a
	 * health endpoint or render as a degraded-banner source. Also exposed as
	 * the gauges `presence_self_preservation_active` / `_held` and the
	 * counter `presence_self_preservation_activations_total`.
	 */
	selfPreservation(): { enabled: boolean; active: boolean; since: number | null; held: number };

	/**
	 * Drain the pending diff buffer synchronously. The diff buffer
	 * normally flushes after the topicThrottle interval following a join / leave /
	 * update; call this when a test or graceful-shutdown path needs
	 * the `diff` to land before the await chain continues.
	 */
	flushDiffs(): void;

	/**
	 * Delete every instance's presence entries under this client's keyPrefix.
	 * Members connected to this instance must rejoin. Other instances keep
	 * theirs and write the rows again on their next heartbeat.
	 * Use destroy() for per-instance shutdown.
	 */
	clear(): Promise<void>;

	/** Stop heartbeat timer and Redis subscriber. */
	destroy(): void;

	/**
	 * Ready-made WebSocket hooks for zero-config presence.
	 *
	 * `subscribe` joins regular topics and observes `__presence:*` topics,
	 * both under `snapshotRateLimit`.
	 * An `authorizationOnly` check does neither, but a tap check still
	 * enforces the underlying room grant.
	 * `message` serves the client's `presence-snapshot` and `presence-update`
	 * frames; a `presence-update` frame writes only the names
	 * `clientUpdateFields` lists. `unsubscribe` removes presence from a single topic when the
	 * client unsubscribes (requires core adapter v0.4.0+). `close` calls
	 * `leave`.
	 *
	 * `subscribe` resolves to the platform's denial reason on a `__presence:*`
	 * topic the caller may not observe, to `'INVALID_TOPIC'` when the topic
	 * after the prefix is empty, `__`-prefixed, or contains a double quote, a
	 * backslash or a control character, to `'RATE_LIMITED'` when a join of a
	 * regular topic did not get its turn or lost the topic before it was done,
	 * and to `undefined` otherwise. Wrapping it means RETURNING that value:
	 * the adapter reads anything that is not `false` or a string as ALLOW, so
	 * swallowing it withholds the roster while still subscribing the socket to
	 * the topic or to the tap channel, which feeds it every later diff.
	 *
	 * `subscribe` is marked as a plugin side effect, so exporting it as-is
	 * does not count as the app taking over the topic decision: with
	 * `authorizeWireSubscribe` armed, the server-grant gate stays in force for
	 * every application topic. A wrapper function is app code and is not
	 * marked; the gate steps aside for it as the adapter documents. An app that
	 * exports `upgrade` arms the gate by default, so it decides in such a wrapper
	 * or grants topics with `platform.subscribe`.
	 *
	 * With public topics the exported hook also lets a connection see the
	 * roster of a room it does not hold. A wrapper function does not.
	 *
	 * @example
	 * ```js
	 * // src/hooks.ws.js
	 * import { presence } from '#lib/server/presence.js';
	 * export const { subscribe, message, unsubscribe, close } = presence.hooks;
	 * ```
	 */
	hooks: {
		subscribe(ws: WebSocket<any>, topic: string, ctx: { platform: Platform; authorizationOnly?: boolean; wireTopic?: string }): Promise<string | undefined>;
		message(ws: WebSocket<any>, ctx: { data: any; msg?: any; platform: Platform }): true | undefined;
		unsubscribe(ws: WebSocket<any>, topic: string, ctx: { platform: Platform }): Promise<void>;
		/**
		 * Remove the connection from all topics, holding a member for `grace`
		 * ms only after a close code a drop or a navigation produces (see
		 * `grace`). Pass it the whole close context.
		 */
		close(ws: WebSocket<any>, ctx: { platform: Platform; code?: number; leave?: boolean; recovery?: boolean }): Promise<void>;
	};
}

/**
 * Create a Redis-backed presence tracker.
 */
export function createPresence(client: RedisClient | RedisClusterClient, options?: RedisPresenceOptions): RedisPresenceTracker;
