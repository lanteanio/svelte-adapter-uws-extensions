import type { Platform, WebSocket } from '#adapter';
import type { RedisClient, RedisClusterClient } from './index.js';
import type { MetricsRegistry } from '../prometheus/index.js';
import type { CircuitBreaker } from '../shared/breaker.js';

export interface RedisCursorOptions {
	/** Maximum JSON data size in UTF-8 bytes. Invalid, over-depth, or oversized updates are dropped. Default 8192. */
	maxDataBytes?: number;
	/** Local cursor identities retained by this instance, oldest first under pressure. Default 1000000. The independent Redis tracker limit is 10000000 live identities. */
	maxConnections?: number;
	/**
	 * Local mover rooms retained by this instance. Peer-owned cursors survive local eviction.
	 * Each subscriber also keeps at most this many viewport rects, replacing the oldest on a
	 * new report at capacity. Default 1000000.
	 */
	maxTopics?: number;
	/**
	 * Reject cursor `update()` calls whose `topic` string is longer than
	 * this many characters. Generous for typical cursor-topic shapes
	 * (`board:${boardId}:cursor`, etc.). The cap prevents an oversized
	 * topic from anchoring a large internal string in the per-topic
	 * cursor state map. `attach()` throws a `TypeError` for a longer name.
	 *
	 * @default 256
	 */
	maxTopicLength?: number;
	/**
	 * Minimum ms between broadcasts per user per topic.
	 * Trailing-edge timer ensures the final position is always sent.
	 * Default 16 (60Hz) matches the world-state tick rate so an individual
	 * cursor's motion stays smooth at the per-peer wire rate.
	 * @default 16
	 */
	throttle?: number;

	/**
	 * World-state tick rate, in ms. Per-topic aggregate cap on broadcasts:
	 * each topic emits at most one frame per window, carrying the latest
	 * position of up to `maxMovers` cursors that moved; the rest go out in
	 * later windows. Bandwidth per peer scales with
	 * active-mover count, not with mover-count times per-mover rate.
	 * Default 16 (60Hz) suits typical small-to-medium rooms; raise to 33
	 * (30Hz) for high-density rooms where wire bytes matter.
	 * 0 disables the tick; per-cursor `throttle` then governs broadcast rate.
	 * @default 16
	 */
	topicThrottle?: number;
	/** Most local and peer movers one topic delivers per tick. Default 64; Infinity removes the bound. */
	maxMovers?: number;

	/**
	 * Extract user-identifying data from userData.
	 * Announced on the `catalog` / `join` frames every peer on the topic
	 * receives, and stored in Redis with the position.
	 * The default copies only an own `id` whose value is a string or finite
	 * number. Names, colors, profiles, transport metadata and every other field
	 * need an explicit `select`. An explicit `select` is the application's own
	 * policy and its result is used as-is, so make it an allowlist such as
	 * `select: (ud) => ({ id: ud.id, name: ud.name, color: ud.color })`.
	 * @default the `id` field only
	 */
	select?: (userData: any) => any;

	/**
	 * How often to flush coalesced cursor positions to Redis, in ms.
	 * The wire/relay path runs on the per-flush cadence (`topicThrottle`) and
	 * does not wait for storage. This timer only governs the Redis snapshot used
	 * for new-joiner reconcile and cross-instance startup reconcile. 100ms
	 * staleness on the reconcile path is fine for cursors. An instance that
	 * missed a user's first move shows that user once this instance has
	 * stored it, after about one interval.
	 * 0 disables coalescing and stores a snapshot on every flush.
	 * @default 100
	 */
	snapshotIntervalMs?: number;

	/**
	 * Rate limit for client-initiated wire `cursor-snapshot` requests.
	 * Combines a per-`(ws, topic)` cooldown (default `250` ms) with a
	 * burst-capable per-socket token bucket (default burst `240`, refill
	 * `40`/sec) so a reconnect across many rooms passes immediately.
	 * Requests inside the cooldown share one later refresh, and a flood
	 * waits in a bounded queue instead of reaching Redis.
	 * Set `false` to disable.
	 * @default { cooldownMs: 250, burst: 240, refillPerSec: 40 }
	 */
	snapshotRateLimit?: boolean | {
		cooldownMs?: number;
		burst?: number;
		refillPerSec?: number;
	};

	/**
	 * TTL in seconds for Redis hash entries.
	 * Entries are refreshed on every snapshot tick. Stale cursors from crashed
	 * instances are cleaned up automatically after this period.
	 * @default 30
	 */
	ttlSeconds?: number;
	/** Prometheus metrics registry. */
	metrics?: MetricsRegistry;
	/** Circuit breaker instance. */
	breaker?: CircuitBreaker;

	/**
	 * Reject inbound cursor envelopes larger than this many bytes before
	 * `JSON.parse` runs. The inner topic is always validated against the
	 * `__` denylist (the module constructs its own `__cursor:` wrapper
	 * prefix), so no `allowSystemTopics` knob is exposed here.
	 * @default 1048576 (1 MB)
	 */
	maxEnvelopeBytes?: number;

	/**
	 * Extract a `{x, y}` coordinate from cursor `data` for the `minMove`
	 * jitter filter. Defaults to reading finite `data.x` / `data.y`. Return
	 * `null` (or throw) to opt a single frame out of the filter - it is then
	 * always delivered, never dropped. Only consulted when `minMove > 0`.
	 * @default reads finite data.x / data.y
	 */
	position?: (data: any) => { x: number; y: number } | null;

	/**
	 * Minimum movement (Chebyshev distance in the units `position` returns)
	 * from the last broadcast position before a cursor move is fanned out and
	 * relayed across instances. A burst of sub-threshold wobble around a point
	 * is dropped at ingest; when movement stops, the final resting
	 * position is delivered once (so a still cursor is never stranded at a
	 * stale point, and an exact repeat stays dropped): `throttle` ms (at least
	 * one frame of 60 Hz) after a real move, and after a longer trembling when it
	 * has been quiet for 100 ms, or twice `throttle` if that is more. Measured against what
	 * the subscriber last saw, so a slow drift still delivers every `minMove`
	 * units. 0 (default) disables the filter. For integer-pixel cursor data,
	 * `minMove: 1` drops exact-repeat frames at no visual cost; raise to 2-4 to
	 * suppress sub-pixel wobble from high-DPI input. Mirrors the in-memory
	 * cursor plugin's `minMove`.
	 * @default 0
	 */
	minMove?: number;
	/** Per-subscriber viewport culling. Disabled by default; padding and cell default to 256. */
	viewport?: boolean | { enabled?: boolean; padding?: number; cell?: number };
	/** Skip subscribers whose buffered bytes exceed the cap. Disabled by default. */
	backpressure?: boolean | { enabled?: boolean; maxBufferedBytes?: number };
	/**
	 * Binary wire transport. When `true` (the default), cursor frames are sent
	 * as compact binary `0x03` frames to clients that negotiated the
	 * `cursor.protocol:2` capability, and as JSON to everyone else - fully
	 * transparent, no app-code change, and a large wire-size reduction on the
	 * position hot path. Set `false` to force JSON for every client (e.g. to
	 * keep DevTools' WS inspector readable). The wire format is the server's
	 * decision - clients never opt out via a URL parameter.
	 *
	 * Non-`{x, y}`-numeric cursor data (extra fields, non-numeric positions)
	 * transparently falls back to JSON per frame, so richer cursor payloads
	 * keep working regardless of this flag.
	 *
	 * @default true
	 */
	binary?: boolean;
	/**
	 * Short-id dictionary wire. When `true` (the default), a client that
	 * advertised the `cursor.protocol:3` capability receives the compact
	 * dictionary form: each cursor key is announced once, then referenced by a
	 * 1-2 byte per-connection id, so the key bytes leave the wire and decode no
	 * longer allocates a string per entry. Older binary clients keep the
	 * full-string form transparently.
	 *
	 * The dictionary is per-connection stateful, so each capable subscriber's
	 * frame is encoded independently - the foundation's encode-once-send-many no
	 * longer applies to those recipients. A warm dictionary encode is far cheaper
	 * than a full-string encode, so this is a net win (cheaper CPU and smaller
	 * frames) for typical per-process fan-out; only a single process with very
	 * high per-topic subscriber counts (hundreds-plus on one worker) pays more
	 * CPU than the bandwidth is worth. Set `false` there to keep the full-string
	 * binary wire with its single shared encode. Ignored when `binary` is `false`.
	 *
	 * @default true
	 */
	dictionary?: boolean;
}

export interface CursorEntry {
	/** Unique connection key. */
	key: string;
	/** Selected user data. */
	user: any;
	/** Latest cursor/position data. */
	data: any;
}

/**
 * Thrown by `attach()` when the websocket closes before `platform.subscribe`
 * can land. Same shape as `presence.WsClosedError`; catch on `err.code ===
 * 'WS_CLOSED'` for cross-feature handling.
 */
export class WsClosedError extends Error {
	static [Symbol.hasInstance](value: unknown): boolean;
	name: 'WsClosedError';
	code: 'WS_CLOSED';
	operation: string;
	topic: string;
}

/**
 * Thrown by `attach()` when `platform.checkSubscribe` refuses the topic.
 * Authorization runs before anything is granted, so nothing is subscribed
 * or emitted when this throws. Catch on `err.code === 'SUBSCRIBE_DENIED'`
 * and surface `err.reason` to the caller.
 */
export class SubscribeDeniedError extends Error {
	static [Symbol.hasInstance](value: unknown): boolean;
	name: 'SubscribeDeniedError';
	code: 'SUBSCRIBE_DENIED';
	operation: string;
	topic: string;
	reason: string;
}

export interface RedisCursorTracker {
	/**
	 * Opt this connection into receiving cursor updates for `topic`.
	 * Subscribes the connection to the internal `__cursor:` channel via
	 * the platform-trust path (which intentionally bypasses the wire-level
	 * `__`-prefix gate) and sends the current cursor state. Call from your
	 * "join room" RPC, mirroring `presence.join`.
	 *
	 * Without `attach`, the publishes in `update` fan out to an empty
	 * subscriber set and no client ever sees a cursor frame.
	 *
	 * Authorization runs FIRST: nothing is subscribed, granted or emitted
	 * when the platform refuses the topic. The live `__cursor:` subscription
	 * `attach` installs is also what gates the inbound `cursor` /
	 * `cursor-viewport` frames in `hooks.message`. A socket without one cannot
	 * write into the room. A client that may observe the room gets one by
	 * asking for a snapshot, so `attach` is no permission to move.
	 *
	 * @throws {TypeError} before authorizing, when `topic` is not a string,
	 *   is empty or longer than `maxTopicLength`, starts with `__`, or
	 *   contains a double quote, a backslash or a control character.
	 * @throws {SubscribeDeniedError} (`err.code === 'SUBSCRIBE_DENIED'`, with
	 *   `err.reason` carrying the platform's denial reason) if
	 *   `platform.checkSubscribe` refuses `topic`, and with `'FORBIDDEN'` if
	 *   the socket held `topic` when authorization began and no longer holds
	 *   it when authorization resolves. Tracker detach, socket close, and
	 *   wire or platform unsubscribe cancel a pending attach. A declined
	 *   pending lane returns 'FORBIDDEN'. A full subscription registry returns
	 *   'RATE_LIMITED'. A platform without `checkSubscribe` is refused with
	 *   'FORBIDDEN' before the socket is looked at, and the platform's denial
	 *   reason is reported even when the socket closed while the check ran.
	 * @throws {WsClosedError} if the socket closes before the subscription lands
	 *   and nothing else refused it.
	 *   Subscription refusal sends no snapshot and allocates no cursor identity.
	 */
	attach(ws: WebSocket<any>, topic: string, platform: Platform): Promise<void>;

	/**
	 * Stop this connection from receiving cursor updates for `topic`, and end
	 * its right to send `cursor` / `cursor-viewport` frames for it. A roster
	 * read still in flight for the room sends nothing more. The connection's own
	 * cursor leaves the room, as it does whenever the connection loses
	 * `__cursor:{topic}` some other way. Safe to call on a
	 * closed connection. uWS releases subscriptions on disconnect
	 * automatically, so `detach` is only needed when a still-connected user
	 * leaves a room. The client's next snapshot request subscribes it again
	 * while it may observe the room. To take that away, withdraw the room with
	 * `platform.unsubscribe(ws, topic)` and refuse it in a `subscribe` hook of
	 * your own. With public topics only a `message` hook can. May be called
	 * while attach awaits authorization. Omitting the platform still withdraws
	 * the tracked subscription.
	 */
	detach(ws: WebSocket<any>, topic: string, platform?: Platform): void;

	/**
	 * Broadcast a cursor position update. Throttled per user per topic.
	 * Call this from your `message` hook when you receive cursor data.
	 * A non-string or empty topic, and data that is oversized, too deep or not
	 * serializable as JSON, is dropped without storing anything; these checks
	 * run first.
	 *
	 * @throws {TypeError} Topic contains quotes, backslashes, or control
	 *   characters. Thrown after the data checks and before any state, timer or
	 *   subscription is created.
	 */
	update(ws: WebSocket<any>, topic: string, data: any, platform: Platform): void;

	/**
	 * Remove a connection's cursor state from a specific topic, or all topics if omitted.
	 * Call this from your `close` hook. With a topic it hides the cursor and keeps
	 * the connection in the room: its next move shows the cursor again. The
	 * departure stands even if Redis refuses the deletion; a later call or the
	 * close retries it.
	 */
	remove(ws: WebSocket<any>, platform: Platform, topic?: string): Promise<void>;

	/**
	 * Right-to-erasure: remove a user's cursors from every topic across the
	 * cluster, matching the userId against `value.user` (a string or number whose
	 * text is the userId, or an object with such an `id`/`userId`). Returns cursor
	 * entries removed.
	 * A tenant matches only `@t/<tenantId>/` topics; null matches only topics
	 * outside the tenant namespace.
	 * Erasure runs independently of the shared circuit breaker so it can
	 * finish a pending deletion while the circuit is open.
	 * A failed scan, deletion or relay rejects with code ERASURE_INCOMPLETE and
	 * a removed count for confirmed deliveries. Retry with the same identity.
	 * Rejects with `TypeError` when `tenantId` is neither `null` nor 1-64
	 * characters of `[a-zA-Z0-9_.:-]`.
	 */
	purgeUser(tenantId: string | null, userId: string): Promise<number>;

	/**
	 * Subscribe a viewer to a topic and send it the current state as ordered
	 * events on `__cursor:{topic}`: `time` (`{t}`, the server clock seed),
	 * `you` (`{key}`, the connection's own roster key - allocated here
	 * without announcing a join, so a pure viewer is never broadcast to
	 * others), then `catalog` (`[{key, user}, ...]`) followed by `bulk`
	 * (`[{key, data}, ...]`). An empty board receives the same
	 * four events with an empty `catalog` and `bulk`, which clears the cursors
	 * a reconnecting client still shows.
	 *
	 * The connection has to be allowed to observe the room, which
	 * `platform.checkSubscribe(ws, topic, { requireGrant: true })` decides.
	 * It then receives later joins, moves and departures like an attached
	 * one, until it leaves or loses the room, is detached or closes, and may
	 * send moves itself.
	 * A refused connection receives nothing and the call resolves. Losing
	 * the subscription while the state is read ends the read. `attach`
	 * includes a snapshot.
	 */
	snapshot(ws: WebSocket<any>, topic: string, platform: Platform): Promise<void>;

	/**
	 * Get current cursor positions for a topic across all instances.
	 */
	list(topic: string): Promise<CursorEntry[]>;

	/**
	 * Record a subscriber's viewport. Malformed rectangles are ignored; zoom
	 * defaults to 1. A closed socket records nothing. Each subscriber keeps at
	 * most `maxTopics` rects; a report for a new room at capacity replaces the
	 * oldest. Unsubscribing from the room or its cursor tap releases the rect
	 * immediately. Detach and socket close also release the corresponding rects.
	 */
	viewport(ws: WebSocket<any>, topic: string, rect: { x: number; y: number; w: number; h: number; zoom?: number }): void;
	/** Last reported viewport, or null if this subscriber has not reported one. */
	viewportFor(ws: WebSocket<any>, topic: string): { x: number; y: number; w: number; h: number; zoom: number } | null;

	/** Clear all cursor state (local and Redis). */
	clear(): Promise<void>;

	/** Stop the Redis subscriber and clear local timers. */
	destroy(): void;

	/**
	 * Snapshot of scheduler health. Always available, near-zero cost.
	 *
	 * - `flushes`: total tick-driven flushes since tracker creation.
	 * - `driftMeanMs`: mean (target_deadline - actual_fire_time) across
	 *   all tick-driven flushes. 0 means perfect cadence; values >
	 *   `topicThrottle` indicate sustained event-loop saturation or CPU
	 *   contention (consider a dedicated-CPU instance, or raise
	 *   `topicThrottle`).
	 * - `driftMaxMs`: largest single observed late fire. Useful for
	 *   spotting one-off GC pauses vs. sustained drift.
	 * - `dirtyTopicsCurrent`: topics with pending coalesced entries right
	 *   now. Should hover near zero in healthy operation.
	 * - `activeTopicsTotal`: topics with at least one local cursor.
	 * - `jitterDropped`: cursor moves dropped by the `minMove` jitter filter
	 *   before they reached the flush scheduler. Always 0 when `minMove` is 0
	 *   (the default).
	 *
	 * Leading-edge synchronous flushes are not counted in drift stats -
	 * they fire on the call thread, not via the scheduler.
	 */
	stats(): {
		flushes: number;
		driftMeanMs: number;
		driftMaxMs: number;
		dirtyTopicsCurrent: number;
		activeTopicsTotal: number;
		jitterDropped: number;
		viewportsReported: number;
		perSubscriberFlushes: number;
		bpSkips: number;
		culledEntriesDropped: number;
		/** Mover-ticks deferred by maxMovers, counted once per deferred tick. */
		moversDeferred: number;
	};

	/**
	 * Ready-made WebSocket hooks for cursor tracking.
	 *
	 * Pass the adapter context unchanged. A parsed object in `ctx.msg`
	 * takes precedence and needs no `ctx.data`. Otherwise pass a parsed
	 * object or UTF-8 JSON bytes (ArrayBuffer or Uint8Array) in `ctx.data`.
	 * `message` returns `true` for `cursor`, `cursor-snapshot` and
	 * `cursor-viewport` frames, even when access is denied, and `undefined`
	 * for other messages. Moves and viewport reports require a live cursor
	 * subscription. A snapshot request subscribes the connection, as
	 * `snapshot()` does, within `snapshotRateLimit`.
	 * `close` removes the connection's cursors from all topics.
	 *
	 * `subscribe` fires for an inbound `__cursor:*` subscribe frame only where
	 * the app opted into `allowSystemTopicSubscribe`; the adapter's wire-level
	 * `__`-prefix gate denies it otherwise. When it does fire it authorizes
	 * the topic exactly as `snapshot()` does, subscribes the connection and
	 * sends the snapshot. Calling `tracker.attach(ws, topic, platform)` from the
	 * app's "join room" RPC remains the path that does not depend on that
	 * opt-in.
	 *
	 * It resolves to `'INVALID_TOPIC'` for a name `attach()` would reject, to
	 * the platform's denial reason when authorization fails, and to
	 * `undefined` otherwise. It is marked as a plugin side effect, so
	 * exporting it as-is does not disarm an armed `authorizeWireSubscribe`
	 * server-grant gate for application topics. With public topics it also
	 * lets a connection watch the cursors of a room it does not hold. That
	 * check carries `authorizationOnly` and itself subscribes nothing.
	 *
	 * Wrapping it means RETURNING that value:
	 * the adapter reads anything that is not `false` or a string as ALLOW, so
	 * swallowing it withholds the snapshot while still subscribing the socket
	 * to the broadcast channel - the larger half of what the gate prevents.
	 *
	 * @example
	 * ```js
	 * // src/hooks.ws.js
	 * import { cursors } from '#lib/server/cursors.js';
	 * export const { message, close } = cursors.hooks;
	 * ```
	 *
	 * When chaining handlers, use `if (cursors.hooks.message(ws, ctx)) return;`
	 * before passing `ctx` to the next handler.
	 */
	hooks: {
		subscribe(ws: WebSocket<any>, topic: string, ctx: { platform: Platform; authorizationOnly?: boolean }): Promise<string | undefined>;
		message(ws: WebSocket<any>, ctx: { platform: Platform } & (
			{ data: any; msg?: any } | { msg: object; data?: any }
		)): true | undefined;
		close(ws: WebSocket<any>, ctx: { platform: Platform }): Promise<void>;
	};
}

/**
 * Create a Redis-backed cursor tracker.
 */
export function createCursor(client: RedisClient | RedisClusterClient, options?: RedisCursorOptions): RedisCursorTracker;
