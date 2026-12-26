/**
 * Redis-backed cursor / ephemeral state plugin for svelte-adapter-uws.
 *
 * Same API as the core createCursor plugin, but cursor positions are shared
 * across instances via Redis. Each instance throttles locally (same
 * leading/trailing edge logic as the core), then relays broadcasts through
 * Redis pub/sub so subscribers on other instances see cursor updates.
 *
 * Wire shape (channel `__cursor:{topic}`):
 *   - `catalog`  [{key, user}, ...]   - sent on attach + on subscriber-startup
 *                                       reconcile. Roster of users on this topic.
 *   - `join`     {key, user}          - announces a single mover or refreshes one.
 *   - `roster`   [{key, user}, ...]   - adds new movers or renews membership.
 *   - `update`   {key, data}          - single-mover position update.
 *   - `bulk`     [{key, data}, ...]   - coalesced multi-mover positions.
 *   - `remove`   {key}                - user is gone (catalog + positions cleared).
 *   - `time`     {t}                  - server wall clock, leads every snapshot reply.
 *                                       Single-target; never relayed.
 *   - `you`      {key}                - the receiving connection's own roster key,
 *                                       sent once per (connection, topic) before its
 *                                       first join and in every snapshot reply between
 *                                       `time` and `catalog`. Single-target; never
 *                                       relayed (each replica names its own sockets).
 *
 * Separating user metadata (catalog) from per-frame positions cuts the per-flush
 * wire payload from ~100 bytes per cursor to ~16 bytes per cursor, and cuts the
 * Redis pub/sub relay envelope by the same factor. Catalog churn is O(joins +
 * leaves), not O(active-cursor count x rate).
 *
 * Storage layout:
 *   - Hash `{prefix}cursor:{topic}` holds either a generation pointer or
 *     the rows and receipts. Positions in the active hash use connectionKey as
 *     their field. Rows carry user, data, activation, primary time and a
 *     renewal flag. A positive `snapshotIntervalMs` coalesces writes. New joiners
 *     reading the hash see at most `snapshotIntervalMs`-stale data, which is
 *     fine for cursor reconcile.
 *   - Channel `{prefix}cursor:events` - pub/sub for join/update/bulk/remove relay,
 *     and for `stored`, which names movers again once their first row exists.
 *
 * Hash entries expire via TTL so stale cursors from crashed instances
 * get cleaned up automatically.
 *
 * @module svelte-adapter-uws-extensions/redis/cursor
 */

import { types } from 'node:util';
import { AsyncLocalStorage } from 'node:async_hooks';
import { createHash } from 'node:crypto';
import { keepClientCommandDataOutOfErrors } from '../shared/command-errors.js';
import {
	microtask,
	randomBytes,
	monotonicNow,
	wallEpoch,
	setTimer,
	clearTimer,
} from '../shared/runtime.js';
import { evalCached } from '../shared/eval-cached.js';
import { READ_REDIS_NOW } from '../shared/scripts.js';
import { escapeScanLiteral, scanAndUnlink, scanKeys } from '../shared/redis-scan.js';
import { topicInTenant } from '../shared/tenant-topic.js';
import { isTenantId, userIdText } from '../shared/forget-identity.js';
import { MAX_CURSOR_WS, MAX_CURSOR_TOPICS } from '../shared/caps.js';
import { createBusValidator } from '../shared/bus-validate.js';
import { WsClosedError, SubscribeDeniedError, operationError } from '../shared/errors.js';
import { isFramableTopic } from '../shared/frame-topic.js';
import { removeWsSubscription, hasWsSubscription, observerLane, markSideEffectHooks } from '../shared/ws-subscriptions.js';
import cursorPlugin from '#adapter-module/plugins/cursor';
import subscriptions from '#adapter-module/subscriptions';
const { createCursorWireCodec } = cursorPlugin;
const {
	isSubscriptionSettled, observeSubscriptionRemovals, pendingSubscribe, releaseSubscription,
	// An adapter without this export cannot say that a grant is running.
	afterServerGrant = (_ws, _topic, serve) => serve()
} = subscriptions;
import { ERASE_FIELD, erasureReader, parseSnapshot, readSnapshot } from './cursor/erase.js';
import { EVENTS } from './cursor/events.js';
import { createRenewals } from './cursor/renewals.js';
import { _warnCursorHooksMessageShape } from './cursor/diagnostics.js';
import { exceedsDepth, MAX_PROJECTION_DEPTH } from '../shared/sensitive-names.js';
import { resolveCursorOptions } from './cursor/options.js';
import { createRemoveBuffer } from './cursor/remove-buffer.js';
import { createRedisIo } from './cursor/redis-io.js';
import { createRoster } from './cursor/roster.js';
import { createInputDropReporter } from '../shared/input-drops.js';
import { admittedBreaker, guardBreaker } from '../shared/breaker-admission.js';
import { EXTENSIONS_ERROR_IDS } from '../error-registry.js';
import { createScheduler } from './cursor/scheduler.js';
import { defineOptions, option, timerCeiling, wholeExpiry } from '../shared/options.js';
import { SNAPSHOT_RATE_LIMIT_KEYS } from '../shared/snapshot-rate-limit.js';

export { WsClosedError, SubscribeDeniedError };

// emit()'s options: a worker-local frame with no seq (see emit).
const WIRE_OPTIONS = Object.freeze({ relay: false, seq: false });
const JSON_OPTIONS = Object.freeze({ relay: false, compress: false, seq: false });
const MESSAGE_DECODER = new TextDecoder('utf-8', { fatal: true });

function isEnvelope(value) {
	return value !== null && typeof value === 'object' && !Array.isArray(value);
}

function cursorEnvelope(ctx) {
	// Reading ctx.data materializes JSON for an already decoded cursor.move:1.
	const msg = ctx.msg;
	if (isEnvelope(msg)) return msg;
	const data = ctx.data;
	if (types.isArrayBuffer(data) || ArrayBuffer.isView(data)) {
		// Other protocols pass through here when the app chains message hooks.
		let parsed;
		try { parsed = JSON.parse(MESSAGE_DECODER.decode(data)); } catch { return; }
		if (isEnvelope(parsed)) return parsed;
		return;
	}
	if (isEnvelope(data)) return data;
	_warnCursorHooksMessageShape(data);
}


/**
 * @typedef {Object} RedisCursorOptions
 * @property {number} [maxConnections=1000000] - Local cursor identities retained by this instance, oldest first under pressure.
 * @property {number} [maxTopics=1000000] - Local mover rooms retained by this instance. Peer-owned cursors survive local eviction.
 *   Each subscriber also keeps at most this many viewport rects, replacing the oldest on a new report at capacity.
 * @property {number} [maxDataBytes=8192] - Maximum JSON data size in UTF-8 bytes; invalid or oversized updates are dropped.
 * @property {number} [maxTopicLength=256] - Longest topic name, in UTF-16 code units, that
 *   `update()` accepts; a longer one is dropped. The cap keeps an oversized name from
 *   anchoring a large string in the per-topic cursor state.
 * @property {number} [throttle=16] - Minimum ms between broadcasts per user per topic.
 *   Trailing-edge timer fires to ensure the final position is always sent.
 *   Default 16 (60Hz) matches the world-state tick rate so an individual cursor's
 *   motion stays smooth at the per-peer wire rate set by `topicThrottle`.
 * @property {number} [topicThrottle=16] - World-state tick rate, in ms.
 *   Per-topic aggregate cap on broadcasts: each topic emits at most one frame
 *   per window, carrying the latest position for every cursor that moved.
 *   Bandwidth per peer scales with active-mover count, not with mover-count
 *   times per-mover rate. Default 16 (60Hz) suits typical small-to-medium
 *   rooms; raise to 33 (30Hz) for high-density rooms where wire bytes matter.
 *   0 disables the tick; per-cursor `throttle` then governs broadcast rate.
 * @property {number} [maxMovers=64] - Most local and peer movers delivered per topic per tick. Infinity removes the bound; topicThrottle: 0 bypasses it.
 * @property {number} [snapshotIntervalMs=100] - How often to flush coalesced
 *   cursor positions to Redis HSET. The wire/relay path runs on the per-flush
 *   cadence (above) and does not wait for HSET; this timer only governs the
 *   Redis snapshot used for new-joiner reconcile and cross-instance startup
 *   reconcile. 100ms staleness on the reconcile path is fine for cursors.
 *   0 disables coalescing and reverts to per-flush HSET (legacy behavior).
 * @property {(userData: any) => any} [select] - Extract user-identifying data from userData.
 *   By default only an own `id` whose value is a string or finite number is copied.
 *   An explicit select is the application's own policy and its result is used as-is.
 * @property {number} [ttlSeconds=30] - TTL in seconds for hash entries. Should be longer than
 *   the expected gap between updates. Entries are refreshed on every snapshot tick.
 * @property {(data: any) => ({ x: number, y: number } | null)} [position] - Extract a
 *   `{x, y}` coordinate from cursor `data` for the `minMove` jitter filter. Defaults to
 *   reading finite `data.x` / `data.y`. Return null (or throw) to opt a frame out of the
 *   filter (it is always delivered). Only consulted when `minMove > 0`.
 * @property {number} [minMove=0] - Minimum movement (Chebyshev distance in the units
 *   `position` returns) from the last broadcast position before a cursor move is fanned
 *   out. A burst of sub-threshold wobble is dropped at ingest, then a debounced settle
 *   delivers the final resting position once movement stops. 0 (default) disables the
 *   filter, broadcasting every accepted move. For integer-pixel data, `minMove: 1` drops
 *   exact-repeat frames at no visual cost. Mirrors the in-memory cursor plugin's `minMove`.
 * @property {boolean | { enabled?: boolean, padding?: number, cell?: number }} [viewport] - Per-subscriber
 *   viewport culling (opt-in, default off). When enabled, each subscriber that reports a
 *   viewport rect (via a `{type:'cursor-viewport', topic, rect}` frame or `tracker.viewport`)
 *   receives only the moving cursors inside that rect plus a `padding` overscan; a subscriber
 *   that never reports a rect is treated as whole-board and is never culled. Culling runs
 *   against the combined local + peer cursor set on each replica, so a peer-origin cursor is
 *   culled identically to a local one and the rect never crosses Redis. `true` is shorthand
 *   for `{ enabled: true }`. `padding` (default 256) is the board-unit overscan, widened by
 *   `1/zoom` when zoomed out; `cell` (default 256) is the spatial-index cell size.
 * @property {boolean | { enabled?: boolean, maxBufferedBytes?: number }} [backpressure] - Per-subscriber
 *   backpressure drop (opt-in, default off). When enabled, a subscriber whose queued bytes
 *   exceed `maxBufferedBytes` (default 1048576) is skipped for the current flush and catches
 *   up on the next flush with the latest coalesced positions - cursors are latest-value, so a
 *   skipped subscriber never accumulates a backlog. `true` is shorthand for `{ enabled: true }`.
 */

/**
 * @typedef {Object} CursorEntry
 * @property {string} key - Unique connection key.
 * @property {any} user - Selected user data.
 * @property {any} data - Latest cursor/position data.
 */

/**
 * @typedef {Object} RedisCursorTracker
 * @property {(ws: any, topic: string, platform: import('#adapter').Platform) => Promise<void>} attach
 * @property {(ws: any, topic: string, platform?: import('#adapter').Platform) => void} detach
 * @property {(ws: any, topic: string, data: any, platform: import('#adapter').Platform) => void} update
 * @property {(ws: any, topic: string, rect: any) => void} viewport - Record a subscriber's viewport rect for a topic (viewport culling)
 * @property {(ws: any, topic: string) => ({ x: number, y: number, w: number, h: number, zoom: number } | null)} viewportFor - The subscriber's last reported viewport rect for a topic, or null
 * @property {(ws: any, platform: import('#adapter').Platform, topic?: string) => Promise<void>} remove
 * @property {(topic: string) => Promise<CursorEntry[]>} list
 * @property {() => Promise<void>} clear
 * @property {() => void} destroy - Stop the Redis subscriber
 * @property {() => { flushes: number, driftMeanMs: number, driftMaxMs: number, dirtyTopicsCurrent: number, activeTopicsTotal: number, jitterDropped: number, viewportsReported: number, perSubscriberFlushes: number, bpSkips: number, culledEntriesDropped: number, moversDeferred: number }} stats - Scheduler health snapshot
 */

const validateOptions = defineOptions({
	renamedTtl: true,
	factory: 'createCursor',
	label: 'redis cursor',
	types: 'RedisCursorOptions in redis/cursor.d.ts'
}, {
	// The keys the adapter's in-memory cursor plugin also reads are read
	// exactly as it reads them, so an app moving between the two never meets
	// a refusal only one of them makes.
	maxDataBytes: option.known,
	maxConnections: option.known,
	maxTopics: option.known,
	maxTopicLength: option.known,
	// Both feed a Node timer; the factory's own checks judge the rest.
	throttle: timerCeiling(),
	topicThrottle: timerCeiling(),
	maxMovers: option.known,
	select: option.known,
	position: option.known,
	minMove: option.known,
	viewport: option.known,
	backpressure: option.known,
	binary: option.known,
	dictionary: option.known,
	// The roster confirmation timer waits twice this.
	snapshotIntervalMs: timerCeiling({ scale: 2 }),
	snapshotRateLimit: option.known,
	// Sent to Redis EXPIRE in seconds, and paces the cleanup and prune timers
	// in milliseconds.
	ttlSeconds: wholeExpiry({ unit: 'seconds', also: timerCeiling({ scale: 1000, unit: 'seconds' }) }),
	maxEnvelopeBytes: option.known,
	breaker: option.collaborator,
	metrics: option.collaborator
}, {
	nested: {
		viewport: new Set(['enabled', 'padding', 'cell']),
		backpressure: new Set(['enabled', 'maxBufferedBytes']),
		snapshotRateLimit: SNAPSHOT_RATE_LIMIT_KEYS
	}
});

/**
 * Whether every value the depth walk would visit in `data` is a primitive, so
 * it cannot nest past one level and the walk has nothing to find. Reads
 * exactly what `exceedsDepth` reads: an array by index up to its length,
 * anything else by `Object.keys`. A read that throws answers false, and the
 * walk then decides.
 * @param {unknown} data - a non-null value
 * @returns {boolean}
 */
function isShallow(data) {
	if (typeof data !== 'object') return true;
	const node = /** @type {any} */ (data);
	try {
		if (Array.isArray(node)) {
			for (let i = 0; i < node.length; i++) {
				const value = node[i];
				if (value !== null && typeof value === 'object') return false;
			}
		} else {
			for (const key of Object.keys(node)) {
				const value = node[key];
				if (value !== null && typeof value === 'object') return false;
			}
		}
		return true;
	} catch {
		return false;
	}
}

// A plain position object with primitive fields has a cheap upper bound:
// an escaped UTF-16 code unit takes at most six JSON bytes, and the longest
// number produced by JSON.stringify fits in 25 ASCII bytes. Custom JSON
// conversion, accessors and nested values take the ordinary encoder path.
function fitsFlatData(data, limit) {
	if (typeof data !== 'object' || types.isProxy(data) || Object.getPrototypeOf(data) !== Object.prototype ||
		'toJSON' in data) return false;
	let bytes = 2;
	for (const key of Object.keys(data)) {
		const descriptor = Object.getOwnPropertyDescriptor(data, key);
		if (!descriptor || !('value' in descriptor)) return false;
		const value = descriptor.value;
		bytes += 4 + 6 * key.length;
		if (typeof value === 'number') bytes += 25;
		else if (typeof value === 'string') bytes += 2 + 6 * value.length;
		else if (value === null || typeof value === 'boolean') bytes += 5;
		else return false;
		if (bytes > limit) return false;
	}
	return bytes <= limit;
}

/**
 * The attach() calls whose check is around the running code. attach() asks the
 * application's subscribe hook, and a hook that calls attach() for the topic it
 * is deciding would be asked again by its own call until the stack is full. A
 * list of the pairs being checked would not do: an attach() from another
 * message would find its pair there and report success before the answer.
 * `refused` is undefined until the check has answered.
 * @type {AsyncLocalStorage<{ ws: any, topic: string, outer: any, refused: string | symbol | null | undefined }>}
 */
const attachChecks = new AsyncLocalStorage();

/** The answer to an attach() in a hook whose subscribe was taken back: nothing to open, and nobody to tell. */
const WITHDRAWN = Symbol('withdrawn');

/** The attach() for this connection and topic whose check led to the running code. */
function askingAttach(ws, topic) {
	let attach = attachChecks.getStore();
	while (attach && (attach.ws !== ws || attach.topic !== topic)) attach = attach.outer;
	return attach;
}

/**
 * Create a Redis-backed cursor tracker.
 *
 * @param {import('./index.js').RedisClient} client
 * @param {RedisCursorOptions} [options]
 * @returns {RedisCursorTracker}
 */
export function createCursor(client, options = {}) {
	keepClientCommandDataOutOfErrors(client);
	options = validateOptions(options);
	const {
		maxDataBytes,
		maxConnections,
		maxTopics,
		maxTopicLength,
		throttleMs,
		topicThrottleMs,
		maxMovers,
		snapshotIntervalMs,
		select,
		cursorTtl,
		position,
		finitePosition,
		minMove,
		settleMs,
		tremblingMs,
		bpEnabled,
		bpMaxBufferedBytes,
		viewportEnabled,
		viewportPadding,
		viewportCell,
		perSubscriberWalk,
		snapshots
	} = resolveCursorOptions(options);

	const instanceId = Buffer.from(randomBytes(8)).toString('hex');
	let nextActivation = 0;
	const redis = client.redis;
	const channel = client.key('cursor:events');

	// Binary wire codec (cursor.protocol:2 full-string / :3 short-id dict), built
	// by the adapter's shared factory so the cluster variant speaks the IDENTICAL
	// wire to the bundled in-memory cursor plugin. null when `binary: false`. The
	// per-connection dictionary state lives in the framework (publishWire encodes
	// per-subscriber against it), so we just hand the codec to publishWire.
	const wireCodec = createCursorWireCodec(options);

	/**
	 * Broadcast a cursor wire event to local subscribers. Prefers the binary
	 * publishWire (0x03 frames, uncompressed - the 60Hz hot path) and falls back
	 * to JSON publish ({ compress: false }) when binary is off or the platform
	 * lacks the wire methods (e.g. the unit-test mock). Every frame is local to
	 * this worker: the cross-instance fan-out is this plugin's own Redis relay,
	 * which also reaches the sibling workers of a multi-worker adapter, so the
	 * adapter's in-process relay stays off (`relay: false`). Every frame is also
	 * `seq: false`: positions are absolute and a joining client takes the
	 * snapshot, so the frames make no monotonic promise, and a multi-worker
	 * adapter refuses a publish that would draw its per-worker counter.
	 * @param {string} fullTopic
	 * @param {string} event
	 * @param {any} data
	 * @param {import('#adapter').Platform} platform
	 */
	function emit(fullTopic, event, data, platform) {
		if (wireCodec && typeof platform.publishWire === 'function') {
			platform.publishWire(fullTopic, event, data, wireCodec, WIRE_OPTIONS);
		} else {
			platform.publish(fullTopic, event, data, JSON_OPTIONS);
		}
	}

	/**
	 * Single-target variant of {@link emit} (snapshot catalog + positions).
	 * @param {any} ws
	 * @param {string} fullTopic
	 * @param {string} event
	 * @param {any} data
	 * @param {import('#adapter').Platform} platform
	 */
	function emitTo(ws, fullTopic, event, data, platform) {
		if (wireCodec && typeof platform.sendWire === 'function') {
			platform.sendWire(ws, fullTopic, event, data, wireCodec);
		} else {
			platform.send(ws, fullTopic, event, data, { compress: false });
		}
	}

	const validator = createBusValidator({
		label: 'redis cursor',
		maxBytes: options.maxEnvelopeBytes,
		allowSystemTopics: false,
		allowedSystemTopics: []
	});

	const b = options.breaker;
	const m = options.metrics;
	const inputDropped = createInputDropReporter(m, 'cursor', EXTENSIONS_ERROR_IDS.CURSOR_INPUT_DROPPED);
	const mt = m?.mapTopic || (() => 'all');
	const mUpdates = m?.counter('cursor_updates_total', 'Cursor update calls', ['topic']);
	const mBroadcasts = m?.counter('cursor_broadcasts_total', 'Cursor broadcasts sent', ['topic']);
	const mThrottled = m?.counter('cursor_throttled_total', 'Cursor updates deferred by throttle', ['topic']);
	const mAttachesAborted = m?.counter('cursor_attaches_aborted_total', 'Cursor attach calls that aborted because the WebSocket closed before subscription completed.', ['topic', 'reason']);

	let connCounter = 0;

	function userDataOf(ws) {
		// Closed-WS race: getWsState (called from `update`) may reach here
		// after an `await` that outlasted the socket; `ws.getUserData()`
		// throws on a freed native handle. Fall back to an empty userData
		// rather than crashing the worker, as the in-memory cursor plugin does.
		let userData = {};
		if (typeof ws.getUserData === 'function') {
			try { userData = ws.getUserData(); } catch { userData = {}; }
		}
		return userData;
	}

	/**
	 * Per-ws state: connection key, selected user data, and which topics this ws
	 * has already announced (`join` emitted). `topics` doubles as the
	 * already-announced set - presence in the set means a join has fired.
	 * `member` is the set of rooms this tracker granted after `authorizeTopic`.
	 * It keeps the connection's identity and relay interest while it watches,
	 * kept separate from `topics` (which tracks join announcement). It is not
	 * the authority for client frames: that is the live native tap.
	 * @type {Map<any, { key: string, user: any, topics: Set<string>, member: Set<string>, stopViewportWatch?: (() => void) | null }>}
	 */
	const wsState = new Map();
	const topicMembers = new Map();
	// The native socket keeps its tap when a cursor identity is evicted. Relay
	// recovery can still reach a live watcher without retaining that socket.
	const watchRefs = new WeakMap();
	const collectedWatchers = new FinalizationRegistry(releaseWatcher);
	const snapshotWaiters = new Map();
	/**
	 * The tap channel name of every watched room, kept for as long as the
	 * room has an entry in `topicMembers`. The frame gate asks the native
	 * layer about it on every frame, and a name concatenated per call costs
	 * more than the native query itself.
	 * @type {Map<string, string>}
	 */
	const tapNames = new Map();

	/**
	 * Whether this connection holds the live native tap for `topic`, the
	 * authority every client `cursor` / `cursor-viewport` frame is judged on,
	 * as in the adapter's in-memory plugin. The tap goes away on `detach`, on
	 * `platform.unsubscribe` of the tap or of the room itself (the tap is a
	 * registered derived topic), and when the socket closes, whether or not
	 * this tracker hears about it. A closed or invalid socket holds nothing.
	 * @param {any} ws
	 * @param {string} topic
	 * @returns {boolean}
	 */
	function hasNativeTap(ws, topic) {
		if (typeof topic !== 'string' || topic.length === 0 || topic.length > maxTopicLength) return false;
		try { return ws.isSubscribed(tapNames.get(topic) ?? '__cursor:' + topic) === true; }
		catch { return false; }
	}

	/**
	 * Whether the connection holds the room itself; null for a closed or
	 * invalid socket, which the callers refuse on their own closed paths.
	 *
	 * `attach` and the subscribe hook read it before and after their
	 * authorization await: a socket that held the room when authorization
	 * began and no longer holds it when it resolves was revoked meanwhile
	 * (`platform.unsubscribe` of the room), and is refused, as the adapter's
	 * observer check re-reads its grants after an async hook. A room held
	 * again by then is a fresh grant and admitted.
	 * @param {any} ws
	 * @param {string} topic
	 * @returns {boolean | null}
	 */
	function holdsRoom(ws, topic) {
		try { return ws.isSubscribed(topic) === true; }
		catch { return null; }
	}

	/**
	 * Mark this connection's in-flight snapshot reads as stale, for one room or
	 * (no `topic`) for every room. A stale read sends nothing more.
	 * @param {any} ws
	 * @param {string} [topic]
	 */
	function supersedeSnapshots(ws, topic) {
		const waiting = snapshotWaiters.get(ws);
		if (!waiting) return;
		if (topic === undefined) {
			for (const pending of waiting.values()) for (const request of pending) request.superseded = true;
		} else {
			for (const request of waiting.get(topic) || []) request.superseded = true;
		}
	}

	/**
	 * Release what this tracker keeps for (ws, topic) on the strength of an
	 * earlier authorization: the granted membership, the relay interest, the
	 * viewport report and the connection's own cursor, which could not move
	 * there any more. Other rooms are untouched. A roster read bound to
	 * the room re-checks its own authority before each send.
	 * @param {any} ws
	 * @param {string} topic
	 * @param {any} [platform] - by default the one the cursor was last moved on
	 */
	function withdrawMembership(ws, topic, platform) {
		const state = wsState.get(ws);
		state?.member.delete(topic);
		unwatchTopic(ws, topic);
		if (state) {
			dropViewport(state, topic);
			// Nobody awaits it here, and an unhandled rejection ends the worker.
			removeCursor(ws, state, topic, platform).catch(() => {});
		}
	}

	/**
	 * Take the connection's cursor off one topic. Resolves once Redis has
	 * answered, also for a caller that comes while the deletion is under way.
	 * @param {any} ws
	 * @param {any} state
	 * @param {string} topic
	 * @param {any} [platform]
	 */
	async function removeCursor(ws, state, topic, platform) {
		const topicMap = topics.get(topic);
		const entry = state.topics.has(topic) ? topicMap?.get(state.key) : undefined;
		if (!entry) {
			state.topics.delete(topic);
			dropWsStateIfIdle(ws, state);
			return;
		}

		if (entry.deleting) return entry.deleting;
		// Viewers here do not wait for Redis, as on a close.
		if (!entry.removing) queueRemove(topic, state.key, platform ?? entry.platform);
		// This activation is over whatever Redis answers. A refused deletion
		// leaves the entry behind only so that another remove() or the close
		// can retry it, and a new move replaces it on the same key.
		entry.removing = true;
		if (entry.timer) { clearTimer(entry.timer); entry.timer = null; }
		if (entry.settleTimer) { clearTimer(entry.settleTimer); entry.settleTimer = null; }
		const flushState = topicFlush.get(topic);
		flushState?.order.delete(flushState.dirty.get(state.key));
		flushState?.dirty.delete(state.key);
		flushState?.joins?.delete(state.key);
		const current = () => topics.get(topic)?.get(state.key) === entry;
		async function retire() {
			let removed;
			try { removed = await broadcastRemove(topic, state.key, entry.activation, current); }
			finally { entry.deleting = undefined; }
			if (!removed || !current()) return;

			topicMap.delete(state.key);
			state.topics.delete(topic);
			if (topicMap.size === 0) {
				dropLocalTopic(topic);
				activeTopics.delete(topic);
				if (!hasLocalInterest(topic)) dropFlush(topic);
				dropTopicPending(topic);
				stopCleanupTimer();
			}
			dropWsStateIfIdle(ws, state);
		}
		return entry.deleting = retire();
	}

	/**
	 * Release this connection's viewport report for one room or (no `topic`)
	 * for every room, with the reporter count each report holds.
	 * @param {{ key: string, stopViewportWatch?: (() => void) | null }} state
	 * @param {string} [topic]
	 */
	function dropViewport(state, topic) {
		const byTopic = subViewport.get(state.key);
		if (byTopic === undefined) return;
		if (topic === undefined) {
			for (const name of byTopic.keys()) dropReporter(name);
			byTopic.clear();
		} else if (byTopic.delete(topic)) {
			dropReporter(topic);
		}
		if (byTopic.size === 0) {
			subViewport.delete(state.key);
			state.stopViewportWatch?.();
			state.stopViewportWatch = null;
		}
	}

	function watchTopic(ws, topic) {
		let members = topicMembers.get(topic);
		if (!members) {
			topicMembers.set(topic, members = new Set());
			tapNames.set(topic, '__cursor:' + topic);
		}
		let watcher = watchRefs.get(ws);
		if (!watcher?.topics.size) {
			watcher = { socket: new WeakRef(ws), topics: new Set(), stop: null };
			watcher.stop = observeSubscriptionRemovals(ws, releaseOnRemoval(watcher));
			watchRefs.set(ws, watcher);
			collectedWatchers.register(ws, watcher, watcher);
		}
		watcher.topics.add(topic);
		members.add(watcher);
	}

	// A tap can go without a call into this tracker: a client that leaves the
	// page unsubscribes it, or the application withdraws the room. The listener
	// lives as long as the socket's registry, so it must not hold the socket.
	function releaseOnRemoval(watcher) {
		return removed => {
			if (!removed?.startsWith('__cursor:')) return;
			const topic = removed.slice('__cursor:'.length);
			const ws = watcher.topics.has(topic) ? watcher.socket.deref() : undefined;
			if (ws) withdrawMembership(ws, topic);
		};
	}

	/** Forget a watcher that has no room left. */
	function dropWatcher(watcher) {
		collectedWatchers.unregister(watcher);
		watcher.stop?.();
	}

	function hasLocalInterest(topic, platform) {
		return topicMembers.has(topic) || topics.has(topic) || platform?.subscribers?.('__cursor:' + topic) > 0;
	}

	function unwatchTopic(ws, topic) {
		releaseWatchTopic(watchRefs.get(ws), topic);
	}

	function releaseWatcher(watcher) {
		for (const topic of watcher.topics) releaseWatchTopic(watcher, topic);
	}

	function clearWatchers() {
		for (const members of topicMembers.values()) for (const watcher of members) {
			if (watcher.topics.size) { watcher.topics.clear(); dropWatcher(watcher); }
		}
		topicMembers.clear();
		tapNames.clear();
	}

	/** Forget a room's flush state, unless joins wait for the next tick: a socket that only holds the topic still needs them. */
	function dropFlush(topic) {
		if (topicFlush.get(topic)?.joins?.size) return;
		topicFlush.delete(topic);
		dirtyTopics.delete(topic);
	}

	function releaseWatchTopic(watcher, topic) {
		if (watcher?.topics.delete(topic) && !watcher.topics.size) dropWatcher(watcher);
		const members = topicMembers.get(topic);
		if (members && members.delete(watcher) && members.size === 0) {
			topicMembers.delete(topic);
			tapNames.delete(topic);
		}
		if (!hasLocalInterest(topic)) {
			roster.release(topic);
			const pending = topicFlush.get(topic);
			if (!pending || pending.dirty.size === 0) dropFlush(topic);
		}
	}

	/**
	 * Per-topic local cursor state. Drives the per-(ws,topic) throttle and the
	 * post-disconnect timer cleanup. The Redis snapshot is the cross-replica
	 * source of truth; this map is the local-replica cache.
	 * @type {Map<string, Map<string, { user: any, data: any, lastBroadcast: number, activation: number, renew: boolean, stored: boolean, timer: any, memberships: Set<string>, platform: any, lastSentPos?: { x: number, y: number }, settled?: boolean, settleTimer?: any, removing?: boolean, deleting?: Promise<void> }>>}
	 */
	const topics = new Map();

	/** @type {Set<string>} */
	const activeTopics = new Set();
	const pendingReads = new Map();

	function evictEntries(rows) {
		if (!rows.length) return;
		for (const [topic, key] of rows) {
			const entries = topics.get(topic);
			const entry = entries.get(key);
			if (entry.timer) clearTimer(entry.timer);
			if (entry.settleTimer) clearTimer(entry.settleTimer);
			entry.memberships.delete(topic);
			entries.delete(key);
			const flush = topicFlush.get(topic);
			flush?.order.delete(flush.dirty.get(key));
			flush?.dirty.delete(key);
			dropKeyPending(topic, key);
			if (!entries.size) {
				dropLocalTopic(topic);
				activeTopics.delete(topic);
				if (!hasLocalInterest(topic)) dropFlush(topic);
			}
			if (!entry.removing) queueRemove(topic, key, entry.platform);
		}
		stopCleanupTimer();
		if (rows.length === 0) return;
		let release;
		try { release = guardBreaker(b); } catch { inputDropped('breaker_open', 'remove'); return; }
		// Bound each Redis pipeline even when the oldest room has many movers.
		for (let offset = 0; offset < rows.length; offset += 128) {
			void removeEntriesBatch(rows.slice(offset, offset + 128), release);
		}
	}

	function evictRoom(topic) {
		evictEntries(Array.from(topics.get(topic).keys(), key => [topic, key]));
	}

	function evictConnection(ws) {
		const state = wsState.get(ws);
		wsState.delete(ws);
		dropViewport(state);
		const rows = [];
		for (const topic of state.topics) if (topics.get(topic)?.has(state.key)) rows.push([topic, state.key]);
		evictEntries(rows);
	}

	function getWsState(ws) {
		let state = wsState.get(ws);
		if (!state) {
			if (wsState.size >= maxConnections) evictConnection(wsState.keys().next().value);
			if (wsState.size >= MAX_CURSOR_WS) {
				throw operationError('CURSOR_CONNECTION_CAPACITY_EXCEEDED',
					`redis cursor: local ws count exceeded ${MAX_CURSOR_WS} on this instance`
				);
			}
			const user = select(userDataOf(ws));
			try { JSON.stringify(user); } catch {
				throw new Error('redis cursor: select() must return JSON-serializable data');
			}
			state = {
				key: instanceId + ':' + (++connCounter),
				user,
				topics: new Set(),
				member: new Set()
			};
			wsState.set(ws, state);
		}
		return state;
	}

	/**
	 * Per-topic aggregate flush state.
	 *
	 * - `dirty`: locally-originated cursors. Flushed locally AND relayed.
	 * - `inboundDirty`: cursors received from peer instances via Redis pub/sub.
	 *   Flushed locally ONLY (re-relaying would loop). Kept separate from
	 *   `dirty` so the relay payload is structurally a subset of the local
	 *   flush, not a per-entry origin check.
	 * - `lastFlush`: target-anchored timestamp of the most recent flush.
	 *   Advanced by `topicThrottleMs` per cycle (not to actual fire time) so
	 *   a single late tick does not compound drift on subsequent cycles.
	 *   Initialized to `monotonicNow() - topicThrottleMs` so the first broadcast
	 *   on a new topic is "cycle ready" without polluting drift stats with
	 *   the full `monotonicNow()` lateness an init of 0 would imply.
	 *
	 * @type {Map<string, { dirty: Map<string, { user: any, data: any, platform: any }>, inboundDirty: Map<string, { data: any, platform: any }>, lastFlush: number }>}
	 */
	const topicFlush = new Map();

	/**
	 * Single scheduler-driven set: topics with at least one dirty entry
	 * awaiting flush. Bounded by mover count, not topic count, so the
	 * per-tick walk does not scan idle topics. Updated synchronously on
	 * `broadcast()` / `enqueueInbound()` and on every tick.
	 *
	 * @type {Set<string>}
	 */
	const dirtyTopics = new Set();

	/**
	 * Per-(subscriber, topic) viewport rect, recorded from the inbound
	 * `cursor-viewport` frame. Outer key is the subscriber's `wsState` key
	 * (`instanceId:counter`); inner key is the topic. Read by the per-subscriber
	 * walk, which never culls a subscriber that has not reported a rect (a
	 * non-reporter is whole-board). A rect goes with its room (`detach`, an
	 * unsubscribed room or tap, or `remove()` of the topic) or with the subscriber (`remove()` on close, `clear()`,
	 * `destroy()`), never by topic eviction or an empty topic. A `wsState`
	 * record that still owns a rect is kept, so its key stays reachable.
	 * @type {Map<string, Map<string, { x: number, y: number, w: number, h: number, zoom: number }>>}
	 */
	const subViewport = new Map();

	/**
	 * Count of distinct subscribers currently reporting a viewport per topic.
	 * Lets a viewport-enabled topic with zero reporters keep the shared
	 * combined-frame fan-out instead of paying the O(local connections)
	 * per-subscriber walk for the same bytes. Maintained alongside `subViewport`:
	 * incremented when a `(subscriber, topic)` rect is first recorded, decremented
	 * once when that rect is released (see `subViewport`), cleared in `clear()` /
	 * `destroy()`.
	 * @type {Map<string, number>}
	 */
	const topicReporters = new Map();

	// Coalesced REMOVE buffer: mass-disconnect O(N^2) fan-out guard (see
	// ./cursor/remove-buffer.js for the setTimeout(0) cross-socket coalescing).
	const { queueRemove: bufferRemove, cancelRemove, clear: clearRemoveBuffer } = createRemoveBuffer();
	function queueRemove(topic, key, platform) {
		topicFlush.get(topic)?.joins?.delete(key);
		bufferRemove(topic, key, platform);
	}

	const roster = createRoster({
		topics, instanceId, cursorTtl, snapshotIntervalMs, inputDropped,
		inUse: (topic) => hasLocalInterest(topic, redisIo.platform()),
		relayed: () => redisIo.readEpoch() !== null,
		revalidate: (topicList) => redisIo.validateRoster(topicList),
		removeMissing: (topic, key, platform) => {
			pendingReads.delete(topic);
			const pending = topicFlush.get(topic);
			pending?.order.delete(pending.inboundDirty.get(key));
			pending?.inboundDirty.delete(key);
			queueRemove(topic, key, platform);
		}
	});

	// The connection key is reusable after a purge. A removal of an earlier
	// activation cannot withdraw its successor's pending snapshot or JOIN.
	function erasureApplies(topic, field, activation) {
		const latest = Math.max(topics.get(topic)?.get(field)?.activation ?? 0, roster.activationOf(topic, field) ?? 0);
		const erased = Number(activation);
		return latest === 0 || (Number.isSafeInteger(erased) && latest <= erased);
	}
	function forgetPosition(topic, field, state, activation) {
		// Erasure covers queued delivery as well as pending persistence.
		// Drop both origins before any I/O can let the next tick run.
		const pending = topicFlush.get(topic);
		if (pending) {
			pending.joins?.delete(field);
			pending.order.delete(pending.dirty.get(field));
			pending.order.delete(pending.inboundDirty.get(field));
			pending.dirty.delete(field);
			pending.inboundDirty.delete(field);
		}
		dropKeyPending(topic, field);
		const entries = topics.get(topic);
		const entry = entries?.get(field);
		if (entry?.timer) clearTimer(entry.timer);
		if (entry?.settleTimer) clearTimer(entry.settleTimer);
		entries?.delete(field);
		if (entries?.size === 0) { dropLocalTopic(topic); activeTopics.delete(topic); }
		state?.topics.delete(topic);
		roster.record(topic, EVENTS.REMOVE, { key: field }, Number(activation));
	}

	function rememberErasure(topic, field, activation, platform) {
		redisIo.forgetGeneration(topic);
		let state;
		if (field.startsWith(instanceId + ':')) {
			for (const connection of wsState.values()) if (connection.key === field) { state = connection; break; }
		}
		forgetPosition(topic, field, state, activation);
		if (platform) queueRemove(topic, field, platform);
	}

	function onPeerMessage(parsed, platform) {
		if (parsed.event === EVENTS.REMOVE && typeof parsed.payload?.key === 'string') {
			// A list or snapshot started after this withdrawal must not join
			// a hash read issued before it, even on an observer-only worker.
			pendingReads.delete(parsed.topic);
			const field = parsed.payload.key;
			const erased = typeof parsed.eraseId === 'string';
			if ((erased || Number.isSafeInteger(parsed.activation)) && !erasureApplies(parsed.topic, field, parsed.activation)) return;
			if (erased) {
				const receivingPlatform = hasLocalInterest(parsed.topic, platform) ? platform : undefined;
				rememberErasure(parsed.topic, field, parsed.activation, receivingPlatform);
				return;
			}
		}
		const watched = hasLocalInterest(parsed.topic, platform);
		// A read in flight may have missed these rows. A watcher that
		// arrives now must not join it.
		if (!watched && parsed.event === EVENTS.STORED) pendingReads.delete(parsed.topic);
		if (!watched && !roster.follows(parsed.topic)) { roster.forget(parsed.topic); return; }
		const payload = roster.record(parsed.topic, parsed.event, parsed.payload, parsed.activation);
		if (!watched || (parsed.event === EVENTS.ROSTER && !payload.length)) return;
		// Receiver-side coalescing for high-frequency cursor-position
		// events. UPDATE / BULK enqueue into the local topic's
		// inboundDirty map so the NEXT local flush emits one combined
		// frame covering local + peer cursors. Pre-change, peer-
		// relayed frames published immediately on receive, producing
		// tight doublets at subscribers (one frame per worker per
		// cycle, ms apart). Now one frame per subscriber per cycle
		// regardless of worker count.
		//
		// Joins from a recovering peer can arrive for the whole room
		// at once. Group them on the receiving worker's tick too.
		if (parsed.event === EVENTS.UPDATE) {
			if (payload) enqueueInbound(parsed.topic, payload.key, payload.data, platform);
		} else if (parsed.event === EVENTS.BULK) {
			for (const entry of payload) enqueueInbound(parsed.topic, entry.key, entry.data, platform);
		} else if (parsed.event === EVENTS.REMOVE && payload) {
			const pending = topicFlush.get(parsed.topic);
			pending?.order.delete(pending.inboundDirty.get(payload.key));
			pending?.inboundDirty.delete(payload.key);
			// Peer-relayed cursor removes are coalesced through the
			// same tick buffer the local close path uses. Without
			// this, a mass-disconnect on one instance produces an
			// equally-sized O(N) immediate-publish storm on every
			// other instance, propagating the OOM risk cluster-wide.
			queueRemove(parsed.topic, payload.key, platform);
		} else if (parsed.event === EVENTS.JOIN && payload) {
			// The same key can return after local room eviction on its owner.
			cancelRemove(parsed.topic, payload.key);
			enqueueJoin(parsed.topic, payload, platform);
		} else if (parsed.event === EVENTS.STORED) {
			for (const { data, ...member } of payload) {
				cancelRemove(parsed.topic, member.key);
				enqueueJoin(parsed.topic, member, platform);
				if (data !== undefined) enqueueInbound(parsed.topic, member.key, data, platform);
			}
		} else if (parsed.event !== EVENTS.JOIN && parsed.event !== EVENTS.REMOVE) {
			emit('__cursor:' + parsed.topic, parsed.event, payload, platform);
		}
	}

	// SCAN can see a reservation before its position is submitted. Suppress
	// local admissions and queued writes until the last overlapping clear
	// finishes so they cannot create a generation behind the scan cursor.
	let clearing = 0;
	const redisIo = createRedisIo({
		inputDropped,
		client,
		redis,
		channel,
		instanceId,
		b,
		validator,
		cursorTtl,
		snapshotIntervalMs,
		activeTopics,
		localEntry: (topic, field) => clearing ? undefined : topics.get(topic)?.get(field),
		activationOf(topic, field) {
			if (clearing) return undefined;
			const entry = topics.get(topic)?.get(field);
			return entry?.removing ? undefined : entry?.activation;
		},
		announce: (topic, movers) => renewals.announce(topic, movers, relay),
		mergeRoster: roster.merge,
		invalidateRead: topic => pendingReads.delete(topic),
		invalidateConfirmations: roster.invalidateConfirmations,
		relayLost: roster.relayLost,
		restoreLocal(platform, snapshots) {
			for (const [topic, entries] of topics) for (const [key, entry] of entries) {
				if (entry.removing || !snapshots.has(topic)) continue;
				// The relay may have missed an erasure while disconnected. A
				// retained receipt must suppress both the write and the JOIN.
				const marker = snapshots.get(topic)?.all[ERASE_FIELD + key];
				if (marker !== undefined) {
					let erased;
					try { erased = Number(JSON.parse(marker).activation); }
					catch { inputDropped('corrupt_entry', 'snapshot_read'); }
					if (!Number.isSafeInteger(erased) || erased <= 0 || erased >= entry.activation) {
						rememberErasure(topic, key, entry.activation, platform);
						continue;
					}
				}
				// A row that outlived the gap was there for every reader.
				if (!(key in snapshots.get(topic).all)) entry.stored = false;
				queueSnapshot(topic, key, entry.user, entry.data, true);
				// Local watchers get the complete catalog in recoverTopic.
				// Keep individual activations on Redis for removal and erasure.
				relay(topic, EVENTS.JOIN, catalogEntry({ key, user: entry.user, renew: entry.renew }), entry.activation);
			}
		},
		watchedTopics: () => topicMembers.keys(),
		recoverTopic(topic, cursors, platform) {
			// A close or a collected watcher may have released the room during the Redis read.
			if (!hasLocalInterest(topic, platform)) { roster.release(topic); return; }
			const catalog = cursors.map(catalogEntry);
			const positions = cursors.filter(c => c.data !== undefined).map(({ key, data }) => ({ key, data }));
			const members = topicMembers.get(topic);
			if (members) {
				for (const watcher of members) {
					const ws = watcher.socket.deref();
					if (!ws) { releaseWatcher(watcher); continue; }
					const pending = snapshotWaiters.get(ws)?.get(topic);
					const requests = pending === undefined ? [] : [...pending];
					const live = requests.filter((request) => snapshotCurrent(ws, request));
					// Catch-up is a read of the room: only a socket that still holds
					// the tap gets it, and a withdrawn one is released here instead.
					// An attach waiting for this recovery will read afterwards. A read
					// already in flight may be stale and must not skip recovery.
					if (live.length > 0 && !live.some((request) => request.reading)) continue;
					const canSend = live.length > 0
						? () => live.some((request) => snapshotCurrent(ws, request))
						: () => isMember(ws, topic);
					sendRoster(ws, topic, catalog, positions, platform, canSend);
					// A send may start a fresh read. Only supersede the reads this
					// recovery found when it began delivering to this socket.
					for (const request of requests) request.superseded = true;
				}
			} else if (cursors.some((entry) => !entry.key.startsWith(instanceId + ':'))) {
				emit('__cursor:' + topic, EVENTS.CATALOG, catalog, platform);
				emit('__cursor:' + topic, EVENTS.BULK, positions, platform);
			}
		},
		onMessage: onPeerMessage,
		erasureApplies,
		rememberErasure,
		inUse: () => wsState.size > 0 || topicMembers.size > 0
	});
	const {
		ensureSubscriber,
		startCleanupTimer,
		startSnapshotTimer,
		stopCleanupTimer,
		relay,
		queueSnapshot,
		hashKey,
		broadcastRemove,
		getTopicPending,
		dropTopicPending,
		dropKeyPending,
		eraseKey,
		removeEntriesBatch,
		removeKeysBatch,
		resetPending,
		dispose
	} = redisIo;

	const renewals = createRenewals(topics, (topic, users, generations, platform) => {
		try { relay(topic, EVENTS.ROSTER, users, generations); } catch { /* the next sweep retries */ }
		try { emit('__cursor:' + topic, EVENTS.ROSTER, users, platform); } catch { /* the next sweep retries */ }
	}, validator.maxBytes, instanceId);
	function dropLocalTopic(topic) {
		redisIo.forgetGeneration(topic);
		topics.delete(topic);
		if (!topics.size) renewals.stop();
		if (!hasLocalInterest(topic)) roster.release(topic);
	}

	const scheduler = createScheduler({
		emit,
		joinOptions: JSON_OPTIONS,
		emitTo,
		relay,
		queueSnapshot,
		mBroadcasts,
		mt,
		perSubscriberWalk,
		viewportEnabled,
		bpEnabled,
		bpMaxBufferedBytes,
		topicThrottleMs,
		maxMovers,
		position,
		viewportCell,
		viewportPadding,
		wsState,
		hasLocalInterest,
		topicFlush,
		dirtyTopics,
		subViewport,
		topicReporters
	});
	const {
		enqueueJoin,
		broadcast,
		enqueueInbound,
		addReporter,
		dropReporter,
		lookupViewport,
		recordJitterDrop,
		statsSnapshot,
		reset: resetScheduler
	} = scheduler;

	/**
	 * Why `topic` cannot be a cursor room, or null when it can. The rules are
	 * update()'s: a non-empty string within `maxTopicLength` that a frame can
	 * carry. A `__`-prefixed name is refused too: the tap channel for it would
	 * be `__cursor:__...`, a second internal namespace.
	 * @param {unknown} topic
	 * @returns {string | null}
	 */
	function invalidTopicReason(topic) {
		if (typeof topic !== 'string') return 'topic must be a string';
		if (topic.length === 0 || topic.length > maxTopicLength) return 'topic must be 1-' + maxTopicLength + ' characters';
		if (topic.startsWith('__')) return 'topic must not start with "__"';
		if (!isFramableTopic(topic)) return 'Topic must not contain quotes, backslashes, or control characters';
		return null;
	}

	/**
	 * Authorize this connection against the REAL topic, the same check a
	 * wire-subscribe to `topic` would run. Returns a denial reason, or null
	 * when the connection may read and write the topic's cursor state.
	 *
	 * Denies when the platform cannot authorize at all: the adapter peer
	 * floor has provided `checkSubscribe` for many releases, so an absent
	 * check means a custom platform, and a missing authorizer must degrade
	 * availability rather than authorization. A throwing check is a denial
	 * too - an authorizer that errors has not said yes.
	 *
	 * @param {any} ws
	 * @param {string} topic
	 * @param {any} platform
	 * @param {{ requireGrant?: boolean, tap?: string }} [options] - `observerLane` for the
	 *   lanes that answer "may this connection SEE what it already holds?".
	 *   Omitted on the grant-establishing lanes, where requiring the grant to
	 *   exist already would deny every legitimate join.
	 * @returns {Promise<string | null>}
	 */
	async function authorizeTopic(ws, topic, platform, options) {
		if (!platform || typeof platform.checkSubscribe !== 'function') return 'FORBIDDEN';
		const verdict = await checkVerdict(ws, topic, platform, options);
		return verdict === true ? 'FORBIDDEN' : verdict;
	}

	/**
	 * Run `platform.checkSubscribe` (which must exist) and read its answer:
	 * null when it allows, its own reason when it denies with a non-empty
	 * string, and true for a denial that carries no reason - a throw, `false`,
	 * or any other truthy value.
	 *
	 * `false` is a DENIAL in the adapter's own subscribe-hook vocabulary.
	 * The shipped adapter normalizes it to 'FORBIDDEN' before we see it, but
	 * this branch exists for custom platforms, and in that threat model
	 * `false` is the likeliest deny value - reading it as allow would invert
	 * the check for exactly the callers it is here to protect.
	 * @param {any} ws
	 * @param {string} topic
	 * @param {any} platform
	 * @param {{ requireGrant?: boolean, tap?: string }} [options]
	 * @returns {Promise<string | true | null>}
	 */
	async function checkVerdict(ws, topic, platform, options) {
		let verdict;
		try {
			verdict = await platform.checkSubscribe(ws, topic, options);
		} catch {
			return true;
		}
		if (verdict === false) return true;
		if (!verdict) return null;
		return typeof verdict === 'string' ? verdict : true;
	}

	/**
	 * Install the tap for `topic` once the application's check allows it.
	 * Resolves to null, or to the refusal in the adapter's order: a platform
	 * that cannot authorize is refused before the socket is looked at, and
	 * the check's own denial reason is answered even when the socket closed
	 * while the check ran. Only a refusal without a reason reports the
	 * closed socket. Without `options` it is a call of server code, which can
	 * come from the application's subscribe hook for the topic. The check then
	 * runs that hook once more, and the tap goes with the subscribe.
	 * @param {any} ws
	 * @param {string} topic
	 * @param {any} platform
	 * @param {{ requireGrant?: boolean, tap?: string }} [options]
	 * @param {Promise<boolean>} [wait] - the turn a rate-limited request waits
	 *   for in the tap's pending lane, so leaving the room or the tap ends it.
	 * @param {boolean} [inHook] - the call can come from the subscribe hook of the topic
	 * @returns {Promise<string | typeof WITHDRAWN | null>}
	 */
	async function admitTap(ws, topic, platform, options, wait, inHook = options === undefined) {
		if (!platform || typeof platform.checkSubscribe !== 'function') return 'FORBIDDEN';
		const tap = '__cursor:' + topic;
		if (isSubscriptionSettled(ws)) return 'WS_CLOSED';
		const held = holdsRoom(ws, topic) === true;
		const watching = hasNativeTap(ws, topic);
		let reason = null;
		let refusedInstall = false;

		async function authorize() {
			const verdict = await checkVerdict(ws, topic, platform, options);
			if (typeof verdict === 'string') reason = verdict;
			return verdict === null;
		}

		async function authorizeBase() {
			let approvedWithoutMembership = false;
			const base = await pendingSubscribe(ws, topic, async lane => {
				if (!await authorize() || lane.cancelled()) return false;
				// Confirm a standing base membership only when the application
				// approved it. An explicit attach can be allowed on an unheld
				// room. In that case settle the base lane without granting it:
				// the cursor owns only the tap and never installs a base grant.
				if (hasWsSubscription(ws, topic)) return true;
				approvedWithoutMembership = !held || holdsRoom(ws, topic) !== false;
				return false;
			}, { runsHook: options === undefined });
			return (base.allowed && base.live) || approvedWithoutMembership;
		}

		async function land({ cancelled, install }) {
			if (wait && !await wait) {
				reason = 'RATE_LIMITED';
				return false;
			}
			if (cancelled() || !await authorizeBase() || cancelled()) return false;
			// A tap that was released natively during the check cancels nothing,
			// but it was withdrawn all the same.
			if (watching && !hasNativeTap(ws, topic)) return false;
			if (install()) return true;
			refusedInstall = true;
			return false;
		}

		function refusal() {
			// A refused install is a closed socket or the subscription cap.
			if (refusedInstall) return isSubscriptionSettled(ws) ? 'WS_CLOSED' : 'RATE_LIMITED';
			if (reason !== null) return reason;
			return isSubscriptionSettled(ws) ? 'WS_CLOSED' : 'FORBIDDEN';
		}
		const { allowed, live, withdrawn } = await pendingSubscribe(ws, tap, land, { inHook });
		if (withdrawn) return WITHDRAWN;
		return allowed && live ? null : refusal();
	}

	/**
	 * The observer lane shared by `snapshot()`, a client's `cursor-snapshot`
	 * request and a wire subscribe to the tap. Subscribes the connection to the
	 * tap, as the adapter's in-memory plugin does, and sends the snapshot.
	 * Resolves to null, or to the refusal, and a refused connection gets nothing.
	 * @param {any} ws
	 * @param {unknown} topic
	 * @param {any} platform
	 * @param {boolean} [limited] - a client's request, subject to `snapshotRateLimit`
	 * @param {boolean} [inHook] - server code asks, possibly from the subscribe hook of the topic
	 * @returns {Promise<string | null>}
	 */
	async function observe(ws, topic, platform, limited = false, inHook = !limited) {
		// Refuse a name attach() would reject before authorizing it.
		if (invalidTopicReason(topic) !== null) return 'INVALID_TOPIC';
		const room = /** @type {string} */ (topic);
		const wait = limited ? snapshots?.request(ws, room) : undefined;
		if (wait === false) return 'RATE_LIMITED';
		const denial = await admitTap(ws, room, platform, observerLane('__cursor:' + room), wait, inHook);
		if (denial !== null) {
			// Releases what an earlier grant left behind when its tap is gone.
			isMember(ws, room);
			// Its turn came, so nothing was sent for it to cool down from.
			if (limited && denial !== 'RATE_LIMITED') snapshots?.unserved(ws, room);
			return denial === 'WS_CLOSED' || denial === WITHDRAWN ? 'FORBIDDEN' : denial;
		}
		await watchRoom(ws, room, platform);
		return null;
	}

	/**
	 * A page of 0.5 asks before it subscribes, and the adapter keeps a refused
	 * request until then. Out here it keeps the topic and not the whole frame.
	 */
	function answerSnapshotRequest(ws, topic, platform) {
		return afterServerGrant(ws, topic, () => observe(ws, topic, platform, true), '__cursor:' + topic);
	}

	/**
	 * Record the grant and send the snapshot, downstream of `admitTap` only.
	 *
	 * A connection that only watches still needs the other instances'
	 * cursors, which arrive on the Redis relay: open it here, not only on
	 * this instance's first move. The socket already has local frames;
	 * the roster is read once the relay is open (see emitSnapshot).
	 * emitSnapshot() itself swallows ws-closed during platform.send (the
	 * state is already committed; clients recover via the next bulk
	 * frame). Intentional asymmetry with subscribe failure in attach().
	 * @param {any} ws
	 * @param {string} topic
	 * @param {any} platform
	 */
	async function watchRoom(ws, topic, platform) {
		// The admission answered a moment ago. A tap withdrawn or a socket
		// closed since then must leave no record behind.
		if (!isMember(ws, topic)) return;
		grantMembership(ws, topic);
		await emitSnapshot(ws, topic, platform, ensureSubscriber(platform));
	}

	/**
	 * Record that this connection was granted `topic`, downstream of
	 * `authorizeTopic` only. The grant keeps the connection's identity and
	 * relay interest; client frames are still judged on the live tap.
	 * @param {any} ws
	 * @param {string} topic
	 */
	function grantMembership(ws, topic) {
		getWsState(ws).member.add(topic);
		watchTopic(ws, topic);
	}

	/**
	 * Fail-closed membership check for the frame hot path and the catch-up
	 * read: the connection must hold the live native tap. Never allocates
	 * per-ws state: an unknown socket is simply not a member.
	 *
	 * This tracker is not the only authorized way onto a cursor channel: a
	 * server path can install the tap itself. A socket holding the tap without
	 * a grant from this tracker is a member all the same, so it registers relay
	 * interest here.
	 *
	 * A cached grant never stands in for the tap. The tap can be withdrawn
	 * without this tracker hearing of it (`platform.unsubscribe` of the room
	 * releases it as a derived topic, and the plugin exports no unsubscribe
	 * hook), so a missing tap releases whatever the earlier grant left
	 * behind, including a subscription-registry entry no native membership
	 * backs any more. That entry is released, not revoked: a wire subscribe
	 * to the same tap still waiting on its authorization stays eligible to
	 * land.
	 * @param {any} ws
	 * @param {string} topic
	 * @returns {boolean}
	 */
	function isMember(ws, topic) {
		if (typeof topic !== 'string' || topic.length === 0 || topic.length > maxTopicLength) return false;
		if (!hasNativeTap(ws, topic)) {
			const state = wsState.get(ws);
			// A server can report a viewport directly, without registering a watcher.
			if (state?.member.has(topic) || topicMembers.get(topic)?.has(watchRefs.get(ws))) {
				withdrawMembership(ws, topic);
			} else if (state) {
				// Its cursor stays: only the server placed it, without a tap.
				dropViewport(state, topic);
				dropWsStateIfIdle(ws, state);
			}
			if (hasWsSubscription(ws, '__cursor:' + topic)) releaseSubscription(ws, '__cursor:' + topic);
			return false;
		}
		if (wsState.get(ws)?.member.has(topic)) return true;
		watchTopic(ws, topic);
		return true;
	}

	/**
	 * Drop the per-ws record once the connection has nothing left in it.
	 *
	 * `topics` alone is NOT the emptiness test: it is populated only by
	 * `update()`, so an attached connection that has not moved yet has an
	 * empty `topics` and a populated `member`. Discarding the record then
	 * would revoke membership for every OTHER room the socket is attached
	 * to - it stays natively subscribed and keeps receiving, but its own
	 * frames are dropped forever, and only a re-attach recovers, under a
	 * new identity key.
	 *
	 * A viewport report is keyed by the record's key, so a record that still
	 * owns one is not idle either: dropped, the report would lose the owner
	 * that releases it, and a later attach would get a new key while close
	 * found no record to clean up. Each report goes with its room (detach, a
	 * withdrawn tap) or with the connection.
	 * @param {any} ws
	 * @param {{ key: string, topics: Set<string>, member: Set<string> }} state
	 */
	function dropWsStateIfIdle(ws, state) {
		if (state.topics.size === 0 && state.member.size === 0 && !subViewport.has(state.key)) wsState.delete(ws);
	}

	/**
	 * Read a topic's persisted cursor hash as stored, through the breaker.
	 * Rethrows the breaker's open-circuit throw and any Redis rejection.
	 * @param {string} topic
	 * @returns {Promise<{ all: Record<string, string>, now: number }>}
	 */
	function readPersisted(topic) {
		const epoch = redisIo.readEpoch();
		const current = pendingReads.get(topic);
		if (current?.epoch === epoch) return current.promise;
		const pending = { epoch, promise: read(topic) };
		const release = () => {
			if (pendingReads.get(topic) === pending) pendingReads.delete(topic);
		};
		pendingReads.set(topic, pending);
		// Without a live relay a peer removal can go unnoticed. Only share
		// synchronous calls then, and never reach across a subscription gap.
		if (epoch === null) microtask(release);
		else pending.promise = pending.promise.finally(release);
		return pending.promise;
	}

	async function read(topic) {
		const admission = redisIo.pendingAdmission(topic);
		if (admission) await admission;
		let release;
		try { release = guardBreaker(b); } catch (err) { inputDropped('breaker_open', 'snapshot_read'); throw err; }
		try {
			const key = hashKey(topic);
			const [all, now] = await Promise.all([redis.hgetall(key).then(rows => readSnapshot(redis, key, rows)), evalCached(redis, READ_REDIS_NOW, 1, key)]);
			admittedBreaker(b, release)?.success();
			return { all, now };
		} catch (err) {
			inputDropped('redis_failure', 'snapshot_read');
			admittedBreaker(b, release)?.failure(err);
			throw err;
		}
	}

	/**
	 * Emit the current roster and positions for `topic` to one socket. Split
	 * out of `snapshot` so the attach path, which has just authorized, does
	 * not pay for a second `checkSubscribe` round trip. Every caller MUST
	 * have authorized first. `relayReady`, when given, is the pending relay
	 * subscription: TIME and YOU go out at once, and the roster is read once
	 * the relay is open, so a join relayed from then on reaches the socket live.
	 * Nothing after that wait allocates per-socket state, so a socket that
	 * closes meanwhile leaves none behind.
	 *
	 * The live tap is asked for again after every await and before every send,
	 * so a detach, an unsubscribe or a close that lands while the roster is
	 * read sends nothing more. Detach and close also mark the read stale
	 * directly.
	 * @param {any} ws
	 * @param {string} topic
	 * @param {any} platform
	 * @param {Promise<void>} [relayReady]
	 */
	async function emitSnapshot(ws, topic, platform, relayReady) {
		let waiting = snapshotWaiters.get(ws);
		if (!waiting) snapshotWaiters.set(ws, waiting = new Map());
		let pending = waiting.get(topic);
		if (!pending) waiting.set(topic, pending = new Set());
		const request = { topic, superseded: false, reading: false };
		pending.add(request);
		try { await emitSnapshotBody(ws, topic, platform, relayReady, request); } finally {
			pending.delete(request);
			if (pending.size === 0 && waiting.get(topic) === pending) waiting.delete(topic);
			if (waiting.size === 0 && snapshotWaiters.get(ws) === waiting) snapshotWaiters.delete(ws);
		}
	}

	/**
	 * Whether a snapshot read may still send: not superseded, the socket still
	 * open, and the live tap still held.
	 * @param {any} ws
	 * @param {{ topic: string, superseded: boolean }} request
	 * @returns {boolean}
	 */
	function snapshotCurrent(ws, request) {
		if (request.superseded) return false;
		try { ws.getBufferedAmount(); } catch { return false; }
		return isMember(ws, request.topic);
	}

	async function emitSnapshotBody(ws, topic, platform, relayReady, request) {
		if (!snapshotCurrent(ws, request)) return;
		// Server time first - even for an empty board - so the requester's
		// smoothing clock is seeded before the first stamped position frame
		// and the request/reply round trip is measurable. Rides the codec's
		// JSON fallback (the codec declines the event), an additive envelope
		// an older client's merge ignores as an unknown event. This replica
		// stamps with ITS clock, the same clock that stamps the position
		// frames it re-encodes, so the client's time axis is consistent
		// regardless of which replica originated a move.
		try {
			emitTo(ws, '__cursor:' + topic, EVENTS.TIME, { t: wallEpoch() }, platform);
		} catch {
			// WebSocket closed before send
		}
		// The requester's own roster key, ahead of the roster it appears in
		// (or will appear in on its first move) - sent even for an empty
		// board. getWsState only allocates the connection key - the join
		// broadcast (and its Redis relay) still keys off `state.topics` on
		// the first move - so a pure viewer is never announced to others by
		// snapshotting. Snapshot-then-move keeps one identity: the key
		// handed out here is the instance-scoped key the later join
		// broadcasts. Single-target via emitTo; never relayed.
		// Asked again first: a send that closes the socket (a backpressure
		// close) runs the close hook synchronously, and an identity allocated
		// after that would never be released.
		if (!snapshotCurrent(ws, request)) return;
		const requesterState = getWsState(ws);
		// `select()` is application code and may itself withdraw the room.
		if (!snapshotCurrent(ws, request)) { dropWsStateIfIdle(ws, requesterState); return; }
		try {
			emitTo(ws, '__cursor:' + topic, EVENTS.YOU, { key: requesterState.key }, platform);
		} catch {
			// WebSocket closed before send
		}
		if (relayReady) await relayReady;
		if (!snapshotCurrent(ws, request)) return;
		request.reading = true;
		// `readPersisted()` rethrows both the breaker's open-circuit throw and any
		// Redis rejection, and every caller of emitSnapshot is reached from a
		// fire-and-forget `hooks.message` branch. An unhandled rejection
		// terminates the worker on Node, and the shipped cursor client sends
		// `cursor-snapshot` on every reconnect - so one Redis outage becomes a
		// self-amplifying crash loop as the reconnect storm re-fires the frame
		// on each replacement worker. A snapshot that cannot be read is a
		// missing snapshot, not a fatal error; the client recovers on the next
		// bulk frame.
		// The roster merge judges each persisted entry on its writer's stamp,
		// and this instance's movers come from its own topic map, so the hash
		// goes to it as stored.
		let cursors;
		try {
			const { all, now } = await readPersisted(topic);
			if (!snapshotCurrent(ws, request)) return;
			cursors = roster.merge(topic, all, platform, now);
		} catch {
			return;
		}
		// An empty roster is sent too: a client that reconnects to a room that
		// emptied meanwhile keeps its old cursors until a catalog replaces them.
		const catalog = cursors.map(catalogEntry);
		const positions = cursors.filter(c => c.data !== undefined).map(({ key, data }) => ({ key, data }));
		sendRoster(ws, topic, catalog, positions, platform, () => snapshotCurrent(ws, request));
	}

	function catalogEntry({ key, user, renew }) {
		return renew ? { key, user, renew: true } : { key, user };
	}

	function sendRoster(ws, topic, catalog, positions, platform, canSend) {
		try {
			if (!canSend()) return;
			emitTo(ws, '__cursor:' + topic, EVENTS.CATALOG, catalog, platform);
			// Sending the catalog can synchronously close the socket or withdraw the room.
			if (canSend()) emitTo(ws, '__cursor:' + topic, EVENTS.BULK, positions, platform);
		} catch { /* closed socket */ }
	}

	/** @type {RedisCursorTracker} */
	const tracker = {
		async attach(ws, topic, platform) {
			// Validate the name before authorizing, so a name no cursor frame
			// can carry fails the way update() fails on it rather than reaching
			// a platform that may not validate names itself.
			const invalid = invalidTopicReason(topic);
			if (invalid) throw new TypeError('cursor.attach: ' + invalid);
			const asking = askingAttach(ws, topic);
			// Called from the hook that is deciding the topic: the attach that
			// asked it grants the tap once it has answered.
			if (asking && asking.refused === undefined) return;
			// Authorize BEFORE granting any membership. Subscribing first and
			// checking afterwards would leave a denied connection subscribed to
			// __cursor:{topic} (receiving every broadcast) and holding the
			// membership the frame gate checks, so the denial would withhold
			// only the snapshot.
			// A hook that did not wait for its attach gets here after its answer.
			// Asking it again would never end, so the answer counts for this call.
			let denial = asking ? asking.refused : null;
			if (denial === null) {
				if (asking && hasWsSubscription(ws, '__cursor:' + topic)) return;
				const attach = { ws, topic, outer: attachChecks.getStore(), refused: undefined };
				denial = 'FORBIDDEN';
				try {
					denial = await attachChecks.run(attach, () => admitTap(ws, topic, platform));
				} finally {
					attach.refused = denial;
				}
			}
			if (denial === WITHDRAWN) return;
			if (denial === 'WS_CLOSED') {
				mAttachesAborted?.inc({ topic: mt(topic), reason: 'ws_closed' });
				throw new WsClosedError('cursor.attach', topic);
			}
			if (denial) throw new SubscribeDeniedError('cursor.attach', topic, denial);
			await watchRoom(ws, topic, platform);
		},

		detach(ws, topic, platform) {
			if (typeof topic !== 'string' || topic.length === 0) return;
			try {
				platform?.unsubscribe?.(ws, '__cursor:' + topic);
			} catch { /* closed, or a platform that cannot unsubscribe */ }
			// The tap is the frame authority, so it must be gone whatever the
			// platform call did: release it directly as well. Idempotent after
			// a platform unsubscribe that already released it.
			removeWsSubscription(ws, '__cursor:' + topic);
			// Membership ends with the subscription: a detached connection
			// must not keep writing cursor state into the room, nor receive a
			// roster read still in flight for it.
			supersedeSnapshots(ws, topic);
			withdrawMembership(ws, topic, platform);
		},

		update(ws, topic, data, platform) {
			// Drop non-string and empty names before staging state. Reject names
			// no frame can carry before allocating a topic. The character check
			// runs only for a topic not yet tracked, so a frame on a live topic
			// pays one Map lookup.
			if (typeof topic !== 'string' || topic.length === 0 || topic.length > maxTopicLength) { inputDropped('invalid_envelope', 'update'); return; }
			if (data !== undefined && data !== null) {
				try {
					if (!fitsFlatData(data, maxDataBytes)) {
						// A UTF-16 code unit encodes to at most three UTF-8 bytes, so a
						// short payload is within the cap without being measured.
						const json = JSON.stringify(data);
						if (json.length * 3 > maxDataBytes && Buffer.byteLength(json) > maxDataBytes) { inputDropped('data_limit', 'update'); return; }
						if (!isShallow(data) && exceedsDepth(data, MAX_PROJECTION_DEPTH)) { inputDropped('data_limit', 'update'); return; }
					}
				} catch { inputDropped('serialization_failed', 'update'); return; }
			}
			if (!topics.has(topic) && !isFramableTopic(topic)) throw new TypeError('Topic must not contain quotes, backslashes, control characters, or unpaired surrogates');
			mUpdates?.inc({ topic: mt(topic) });
			ensureSubscriber(platform);

			const state = getWsState(ws);
			let isFirstOnTopic = !state.topics.has(topic);
			state.topics.add(topic);
			if (!activeTopics.has(topic) && activeTopics.size === 0) {
				activeTopics.add(topic);
				startCleanupTimer();
				startSnapshotTimer();
			} else {
				activeTopics.add(topic);
				startSnapshotTimer();
			}

			let topicMap = topics.get(topic);
			if (!topicMap) {
				if (topics.size >= maxTopics) evictRoom(topics.keys().next().value);
				if (topics.size >= MAX_CURSOR_TOPICS) {
					throw operationError('CURSOR_TOPIC_CAPACITY_EXCEEDED',
						`redis cursor: local topic count exceeded ${MAX_CURSOR_TOPICS} on this instance`
					);
				}
				topicMap = new Map();
				topics.set(topic, topicMap);
				renewals.start();
			}

			let entry = topicMap.get(state.key);
			if (entry?.removing) { entry = undefined; isFirstOnTopic = true; }
			const nowTs = monotonicNow();
			const rejoining = entry && nowTs - entry.lastBroadcast >= cursorTtl * 1000;
			if (!entry) {
				entry = { user: state.user, data, activation: ++nextActivation, renew: false, stored: false, lastBroadcast: 0, timer: null, watched: false, memberships: state.topics, platform };
				topicMap.set(state.key, entry);
				cancelRemove(topic, state.key);
			} else if (rejoining) {
				entry.activation = ++nextActivation;
				entry.stored = false;
				cancelRemove(topic, state.key);
			}
			if (isFirstOnTopic || rejoining) entry.renew = renewals.fits(topic, state.key, state.user, entry.activation);
			// The cursor goes with the tap, also one that no request through this
			// tracker installed, before the first move or after it.
			if (!entry.watched && hasNativeTap(ws, topic)) {
				entry.watched = true;
				watchTopic(ws, topic);
			}
			if (isFirstOnTopic) {
				// Tell the mover which roster key is its own BEFORE the join
				// broadcast announces that key to everyone (the mover included),
				// so the client can attribute the join - and every later frame -
				// to itself. Single-target via emitTo, so the event stays on
				// this replica by construction and never enters the Redis relay:
				// the key only means something to the connection it names. The
				// binary codec declines the event, so it rides the JSON fallback
				// even on a binary-capable connection, and an older client's
				// merge ignores it as an unknown event. `state.topics` is the
				// once-per-(ws, topic) gate, the same one that gates the join.
				emitTo(ws, '__cursor:' + topic, EVENTS.YOU, { key: state.key }, platform);
			}
			if (isFirstOnTopic || rejoining) {
				const member = catalogEntry({ key: state.key, user: state.user, renew: entry.renew });
				enqueueJoin(topic, member, platform);
				relay(topic, EVENTS.JOIN, member, entry.activation);
			}

			// Jitter filter: drop a sub-threshold wobble before it reaches the
			// flush scheduler (and before any cross-instance relay). Measured
			// against the last BROADCAST position (`lastSentPos`, set only on a
			// real broadcast below) so repeated small moves never accumulate into
			// a delivered jump. A dropped move stays as entry.data (so
			// list()/snapshot() see the true position) and arms a debounced settle
			// timer so the final resting position is delivered once movement stops
			// - the cursor is never left stranded at a stale point. pos === null
			// (no usable coordinate) always passes through.
			let pos = null;
			if (minMove > 0) {
				// Re-arm point for the debounced settle: clear any pending timer; a
				// drop below re-arms it, a real broadcast leaves it cleared.
				if (entry.settleTimer) { clearTimer(entry.settleTimer); entry.settleTimer = null; }
				pos = finitePosition(data);
				if (
					!rejoining && pos && entry.lastSentPos &&
					Math.max(Math.abs(pos.x - entry.lastSentPos.x), Math.abs(pos.y - entry.lastSentPos.y)) < minMove
				) {
					entry.data = data; // keep latest for a real move later + snapshot
					entry.user = state.user;
					recordJitterDrop();
					// Deliver the settled position once movement quiesces (debounced:
					// each drop re-armed the timer above). Skipped while a trailing
					// throttle broadcast is pending - that already sends the latest
					// entry.data at the window end. On fire, send only if the rest
					// position differs from the last broadcast, so an exact repeat
					// (minMove: 1) stays dropped.
					if (!entry.timer) {
						const key = state.key;
						entry.settleTimer = setTimer(() => {
							const e = topicMap.get(key);
							if (!e) return;
							e.settleTimer = null;
							e.settled = true;
							const p = finitePosition(e.data);
							if (p && (!e.lastSentPos || p.x !== e.lastSentPos.x || p.y !== e.lastSentPos.y)) {
								e.lastBroadcast = monotonicNow();
								e.lastSentPos = p;
								broadcast(topic, key, e.user, e.data, platform);
							}
						}, entry.settled ? tremblingMs : settleMs);
					}
					return;
				}
				entry.settled = false;
			}

			entry.data = data;
			entry.user = state.user;

			if (nowTs - entry.lastBroadcast >= throttleMs) {
				if (entry.timer) {
					clearTimer(entry.timer);
					entry.timer = null;
				}
				entry.lastBroadcast = nowTs;
				// Anchor the jitter filter against this committed flush. The
				// broadcast is deferred through topicThrottle, but this is the
				// position the subscriber will next see, so the next move is
				// measured against it. Set only on a real broadcast.
				if (pos) entry.lastSentPos = pos;
				broadcast(topic, state.key, state.user, data, platform);
				return;
			}

			mThrottled?.inc({ topic: mt(topic) });
			if (!entry.timer) {
				const key = state.key;
				const user = state.user;
				entry.timer = setTimer(() => {
					const e = topicMap.get(key);
					if (e) {
						e.lastBroadcast = monotonicNow();
						e.timer = null;
						// Record the position actually broadcast (the latest stored
						// data, which may be newer than this call's), never a dropped
						// one. Set only on a real broadcast.
						if (minMove > 0) {
							const p = finitePosition(e.data);
							if (p) e.lastSentPos = p;
						}
						broadcast(topic, key, user, e.data, platform);
					}
				}, throttleMs - (nowTs - entry.lastBroadcast));
			}
		},

		async remove(ws, platform, topic) {
			if (topic === undefined) {
				// A roster read still in flight must not reach a socket that is
				// gone, nor allocate an identity for it afterwards.
				supersedeSnapshots(ws);
				snapshots?.close(ws);
				// Interest must not survive a closed connection, even if another
				// path already dropped its idle per-socket record.
				const watcher = watchRefs.get(ws);
				if (watcher) releaseWatcher(watcher);
			}
			const state = wsState.get(ws);
			if (!state) return;

			if (topic !== undefined) {
				// Drop this subscriber's viewport for the topic first, decrementing
				// the reporter count only if a rect actually existed. A subscriber
				// can report a viewport for a topic it never moved a cursor on (a
				// read-only spectator), so the rect lives in `subViewport` even when
				// the topic is absent from `state.topics`. Running this before the
				// cursor-entry guard below keeps the rect and its reporter from
				// outliving an explicit single-topic remove. Subscriber-keyed:
				// removing one topic never touches the subscriber's other topics.
				dropViewport(state, topic);

				return removeCursor(ws, state, topic, platform);
			}

			// No topic: the connection itself is gone, so its per-ws record has
			// to go with it on EVERY exit from here, including when Redis is
			// unhealthy. The record is keyed by the ws object in a plain Map
			// (not a WeakMap), so a skipped delete pins the closed socket and its selected user
			// data for the life of the process, once per disconnect for as long
			// as the outage lasts; and it now carries the `member` set, leaving
			// an authorization record alive after the connection it authorized.
			//
			// The subscription registry is the OTHER half of membership, so it
			// is cleared here too rather than left to the runtime tearing the
			// connection down. Relying on that teardown makes revocation depend
			// on something outside this module, and anything still holding the
			// socket would keep reading it as a member.
			for (const t of state.member) removeWsSubscription(ws, '__cursor:' + t);
			try {
				const removedTopics = [];
				// Retire local work before yielding to Redis. A flush that runs
				// while the deletion is in flight must not send another move.
				for (const t of state.topics) {
					const topicMap = topics.get(t);
					const entry = topicMap?.get(state.key);
					if (!entry) continue;
					if (entry.timer) clearTimer(entry.timer);
					if (entry.settleTimer) clearTimer(entry.settleTimer);
					removedTopics.push(t);
					if (!entry.removing) queueRemove(t, state.key, platform);
					topicMap.delete(state.key);
					if (topicMap.size === 0) {
						dropLocalTopic(t);
						activeTopics.delete(t);
						if (!hasLocalInterest(t)) dropFlush(t);
						dropTopicPending(t);
					}
					const flushState = topicFlush.get(t);
					flushState?.order.delete(flushState.dirty.get(state.key));
					flushState?.dirty.delete(state.key);
					dropKeyPending(t, state.key);
				}
				state.topics.clear();
				if (removedTopics.length > 0) {
					let release;
					try { release = guardBreaker(b); } catch { inputDropped('breaker_open', 'remove'); }
					if (release) await removeKeysBatch(removedTopics, state.key, release);
				}
			} finally {
				dropViewport(state);
				// A record dropped and recreated while the close awaited Redis (a
				// detach, then a report) goes with the connection too.
				const current = wsState.get(ws);
				if (current !== undefined && current !== state) dropViewport(current);
				wsState.delete(ws);
				stopCleanupTimer();
			}
		},

		async snapshot(ws, topic, platform) {
			// OBSERVER lane: `{ requireGrant: true }`. Without it, a pure-grant
			// deployment - wire-subscribe authorization armed and no app
			// `subscribe` hook - has no hook for the gate to consult, so the
			// check allows every topic name and this lane hands any connected
			// socket any room's roster (member ids and names from `select()`,
			// plus positions) and its later moves. The flag must NOT go on
			// `attach`, which is the grant-ESTABLISHING lane: requiring the grant
			// to exist there would deny every legitimate join.
			//
			// The cursor-snapshot message reaches this lane directly
			// (hooks.message), around the wire-level `__`-subscribe block, so the
			// REAL topic is authorized before anything is subscribed or sent.
			await observe(ws, topic, platform);
		},
		/**
		 * Record this subscriber's viewport rect for a topic, from the inbound
		 * `cursor-viewport` frame. The rect bounds which cursors the subscriber
		 * receives once viewport culling is enabled; a subscriber that never
		 * reports one is treated as whole-board and is never culled. Best-effort:
		 * a malformed rect (missing or non-finite x/y/w/h, or a non-positive
		 * w/h/zoom) is dropped silently so the subscriber stays whole-board
		 * rather than recording a rect that culls to nothing. x/y may be negative
		 * (board coordinates). `zoom` is optional and defaults to 1. The rect is
		 * never relayed across Redis - it is local-replica state only.
		 * @param {any} ws
		 * @param {string} topic
		 * @param {any} rect
		 */
		viewport(ws, topic, rect) {
			if (!rect || typeof rect !== 'object') return;
			const { x, y, w, h } = rect;
			const zoom = rect.zoom === undefined ? 1 : rect.zoom;
			if (![x, y, w, h, zoom].every((n) => typeof n === 'number' && Number.isFinite(n))) return;
			if (w <= 0 || h <= 0 || zoom <= 0) return;
			if (isSubscriptionSettled(ws)) return;
			const state = getWsState(ws);
			let byTopic = subViewport.get(state.key);
			if (!byTopic) {
				state.stopViewportWatch = observeSubscriptionRemovals(ws, (removed) => {
					const room = removed?.startsWith('__cursor:') ? removed.slice('__cursor:'.length) : removed;
					dropViewport(state, room ?? undefined);
					dropWsStateIfIdle(ws, state);
				});
				// A select callback that closed the socket ran before the observer
				// was installed. An open socket without a registry can still report.
				if (!state.stopViewportWatch && isSubscriptionSettled(ws)) {
					dropWsStateIfIdle(ws, state);
					return;
				}
				byTopic = new Map();
				subViewport.set(state.key, byTopic);
			}
			// First rect this subscriber reports for the topic flips it onto the
			// per-subscriber walk; a re-report of an existing topic does not.
			if (!byTopic.has(topic)) {
				// A direct server-side report needs no subscription, so the
				// reports of one connection are bounded as in the adapter: at
				// `maxTopics`, the oldest goes with its reporter count.
				if (byTopic.size >= maxTopics) {
					const oldest = byTopic.keys().next().value;
					byTopic.delete(oldest);
					dropReporter(oldest);
				}
				addReporter(topic);
			}
			byTopic.set(topic, { x, y, w, h, zoom });
		},

		/**
		 * The last viewport rect this subscriber reported for a topic, or `null`
		 * if it never reported one or the report was released. Read by the
		 * per-subscriber walk, without creating per-socket state.
		 * @param {any} ws
		 * @param {string} topic
		 * @returns {{ x: number, y: number, w: number, h: number, zoom: number } | null}
		 */
		viewportFor(ws, topic) {
			return lookupViewport(ws, topic);
		},

		async list(topic) {
			const { all, now } = await readPersisted(topic);
			const result = [];
			const ttlMs = cursorTtl * 1000;
			for (const key of Object.keys(all)) {
				if (key.startsWith(ERASE_FIELD)) continue;
				try {
					const parsed = parseSnapshot(all[key]);
					if (!parsed || !Number.isFinite(parsed.ts) || !parsed.ts) { inputDropped('corrupt_entry', 'snapshot_read'); continue; }
					if ((now - parsed.ts) > ttlMs) continue;
					result.push({ key, user: parsed.user, data: parsed.data });
				} catch { inputDropped('corrupt_entry', 'snapshot_read'); }
			}
			// Include locally-pending entries that have not yet been flushed
			// to Redis. Without this, a list() call between a broadcast and
			// the next snapshot tick under-reports the cursor we just saw.
			const topicPending = getTopicPending(topic);
			if (topicPending) {
				const seen = new Set(result.map((r) => r.key));
				// A pending value is this instance's newest one and is current
				// until its write; a removal deletes it.
				for (const [key, entry] of topicPending) {
					if (seen.has(key)) continue;
					result.push({ key, user: entry.user, data: entry.data });
				}
			}
			return result;
		},

		/**
		 * Right-to-erasure (`live.forget`): remove a user's cursors from every
		 * topic across the cluster. The cursor hash FIELD is an ephemeral
		 * connection key (not the userId), so this scans `cursor:{*}`, HGETALLs
		 * each topic hash, and matches the userId against `value.user` (the
		 * select() output): a bare string or number whose text is the userId, or
		 * an object with such an `id`/`userId`. Matched fields are HDELeted and a REMOVE is
		 * broadcast atomically on their Redis slot so subscribers drop the
		 * cursor. A select() output that does not surface the userId directly or in
		 * an id/userId field is not addressable here (document your select shape).
		 * A tenant matches only `@t/<tenantId>/` topics; null matches only
		 * topics outside the tenant namespace.
		 * @param {string | null} tenantId
		 * @param {string} userId
		 * @returns {Promise<number>} cursor entries removed
		 */
		async purgeUser(tenantId, userId) {
			if (!isTenantId(tenantId)) {
				throw new TypeError('redis cursor: purgeUser tenant id must be null or 1-64 characters of [a-zA-Z0-9_.:-]');
			}
			if (typeof userId !== 'string' || userId.length === 0) return 0;
			const selected = new Map();
			const states = new Map();
			for (const state of wsState.values()) states.set(state.key, state);
			const matches = user => userIdText(user) === userId || userIdText(user?.id) === userId || userIdText(user?.userId) === userId;
			const selectField = (topic, field, evidence) => {
				let fields = selected.get(topic);
				if (!fields) selected.set(topic, fields = new Map());
				const prior = fields.get(field);
				// The first local observation fixes the generation this call selected.
				// A later scan can find B after A was forgotten and the socket moved.
				if (prior?.activation && (evidence.activation > prior.activation || evidence.receiptActivation > prior.activation)) return;
				if (prior) {
					const activation = prior.activation ?? evidence.activation;
					Object.assign(prior, evidence, { activation });
				} else fields.set(field, evidence);
				// A retry receipt alone cannot establish that the current local
				// occupant still belongs to the identity that was erased.
				if (!evidence.receipt && erasureApplies(topic, field, evidence.activation)) forgetPosition(topic, field, states.get(field), evidence.activation);
			};
			// A mover waiting for its first tick may have no Redis field yet.
			roster.visitKnown((topic, field, user, activation) => {
				if (topicInTenant(tenantId, topic) && matches(user)) selectField(topic, field, { local: true, activation });
			});
			for (const [topic, entries] of topics) {
				if (!topicInTenant(tenantId, topic)) continue;
				for (const [field, entry] of entries) if (matches(entry.user)) selectField(topic, field, { local: true, activation: entry.activation });
			}
			const subject = createHash('sha256').update(JSON.stringify([tenantId, userId])).digest('hex');
			const reader = erasureReader(redis);
			let incomplete = false;
			const prefix = client.key('cursor:{');
			// 0.5 named its cursors without the hash tag. They expire by themselves,
			// but not while a server of 0.5 runs.
			const oldPrefix = client.key('cursor:');
			let removed = 0;
			let keys = [];
			try { keys = await scanKeys(redis, escapeScanLiteral(oldPrefix) + '*'); }
			catch { inputDropped('scan_failed', 'erase'); incomplete = true; }
			for (const fullKey of keys) {
				if (!fullKey.startsWith(prefix) || !fullKey.endsWith('}')) {
					if (fullKey.startsWith(prefix) || !topicInTenant(tenantId, fullKey.slice(oldPrefix.length))) continue;
					try {
						const fields = Object.entries(await reader.hgetall(fullKey)).filter(([, raw]) => {
							try { return matches(JSON.parse(raw)?.user); } catch { return false; }
						}).map(([field]) => field);
						if (fields.length) removed += await redis.hdel(fullKey, ...fields);
					} catch (err) {
						// A key of the application that only looks like one of 0.5.
						if (err?.message?.startsWith('WRONGTYPE')) continue;
						inputDropped('delete_failed', 'erase');
						incomplete = true;
					}
					continue;
				}
				const topic = fullKey.slice(prefix.length, fullKey.length - 1);
				if (!topicInTenant(tenantId, topic)) continue;
				let all;
				try { all = await readSnapshot(reader, fullKey, await reader.hgetall(fullKey)); }
				catch { inputDropped('read_failed', 'erase'); incomplete = true; continue; }
				for (const [field, raw] of Object.entries(all || {})) {
					let parsed;
					try { parsed = parseSnapshot(raw); } catch { inputDropped('corrupt_entry', 'erase'); continue; }
					if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) { inputDropped('corrupt_entry', 'erase'); continue; }
					if (field.startsWith(ERASE_FIELD)) {
						if (parsed.subject === subject && (parsed.state === 'prepared' || parsed.state === 'deleted')) {
							const receiptActivation = Number(parsed.activation);
							selectField(topic, field.slice(ERASE_FIELD.length), {
								receipt: raw,
								receiptActivation: Number.isSafeInteger(receiptActivation) && receiptActivation > 0 ? receiptActivation : undefined
							});
						}
					} else if (matches(parsed.user)) selectField(topic, field, { observed: raw, activation: Number.isSafeInteger(parsed.activation) && parsed.activation > 0 ? parsed.activation : undefined });
				}
			}
			for (const [topic, fields] of selected) for (const [field, evidence] of fields) {
				const result = await eraseKey(topic, field, subject, userId, evidence);
				if (result === 1) removed++;
				if (result < 0) { incomplete = true; inputDropped('delete_failed', 'erase'); }
			}
			stopCleanupTimer();
			if (incomplete) throw Object.assign(operationError('ERASURE_INCOMPLETE', 'redis cursor: could not confirm complete erasure'), { removed });
			return removed;
		},

		async clear() {
			const release = guardBreaker(b);
			clearing++;
			snapshots?.clear();
			try {
				await scanAndUnlink(redis, escapeScanLiteral(client.key('cursor:')) + '*');
				admittedBreaker(b, release)?.success();
			} catch (err) {
				admittedBreaker(b, release)?.failure(err);
				throw err;
			} finally {
				clearing--;
				pendingReads.clear();
			}

			for (const [, topicMap] of topics) {
				for (const [, entry] of topicMap) {
					if (entry.timer) clearTimer(entry.timer);
					if (entry.settleTimer) clearTimer(entry.settleTimer);
				}
			}
			renewals.stop();
			roster.clear();
			resetScheduler();
			clearRemoveBuffer();
			dirtyTopics.clear();
			topics.clear();
			topicFlush.clear();
			for (const state of wsState.values()) dropViewport(state);
			wsState.clear();
			clearWatchers();
			topicReporters.clear();
			activeTopics.clear();
			resetPending();
			stopCleanupTimer();
		},

		destroy() {
			dispose();
			snapshots?.clear();
			pendingReads.clear();
			for (const [, topicMap] of topics) {
				for (const [, entry] of topicMap) {
					if (entry.timer) clearTimer(entry.timer);
					if (entry.settleTimer) clearTimer(entry.settleTimer);
				}
			}
			renewals.stop();
			roster.dispose();
			clearWatchers();
			resetScheduler();
			clearRemoveBuffer();
			dirtyTopics.clear();
			topicFlush.clear();
			for (const state of wsState.values()) dropViewport(state);
			topicReporters.clear();
		},

		/**
		 * Snapshot of scheduler health. Always available, near-zero cost.
		 *
		 * - `flushes`: total tick-driven flushes since tracker creation.
		 * - `driftMeanMs`: mean (target_deadline - actual_fire_time) across
		 *   all tick-driven flushes. 0 means perfect cadence; values >
		 *   `topicThrottle` indicate sustained event-loop saturation or
		 *   CPU contention.
		 * - `driftMaxMs`: largest single observed late fire. Useful for
		 *   spotting one-off GC pauses vs. sustained drift.
		 * - `dirtyTopicsCurrent`: topics with pending coalesced entries
		 *   right now. Should hover near zero in healthy operation; growth
		 *   means tick is falling behind.
		 * - `activeTopicsTotal`: topics with at least one local cursor.
		 * - `jitterDropped`: cursor moves dropped by the `minMove` jitter
		 *   filter before they reached the flush scheduler. Always 0 when
		 *   `minMove` is 0 (the default).
		 * - `viewportsReported`: current count of subscribers with a recorded
		 *   viewport rect, including rects recorded while culling is off. A
		 *   rect is released when its room is detached, when a later frame for
		 *   the room finds the subscription gone, and with the connection.
		 * - `perSubscriberFlushes`: lifetime count of flushes that took the
		 *   per-subscriber walk (viewport culling / backpressure) instead of the
		 *   shared combined frame. NOT reset by clear()/destroy().
		 * - `bpSkips`: lifetime count of per-flush subscriber skips because the
		 *   socket's queued bytes exceeded `backpressure.maxBufferedBytes`. NOT
		 *   reset by clear()/destroy().
		 * - `culledEntriesDropped`: lifetime count of combined entries a
		 *   subscriber's viewport withheld from it across all flushes. NOT reset
		 *   by clear()/destroy().
		 *
		 * Leading-edge synchronous flushes (first call on an idle topic)
		 * are not counted in drift stats - they fire on the call thread,
		 * not via the scheduler.
		 *
		 * @returns {{ flushes: number, driftMeanMs: number, driftMaxMs: number, dirtyTopicsCurrent: number, activeTopicsTotal: number, jitterDropped: number, viewportsReported: number, perSubscriberFlushes: number, bpSkips: number, culledEntriesDropped: number, moversDeferred: number }}
		 */
		stats() {
			return { ...statsSnapshot(), activeTopicsTotal: topics.size };
		},

		// The subscribe hook decides only its own `__cursor:` channel and never
		// an application topic. Marked as a side effect so that exporting it
		// does not make the adapter believe the app took over the topic
		// decision and disarm the server-grant gate for every other topic.
		hooks: markSideEffectHooks({
			async subscribe(ws, topic, { platform, authorizationOnly }) {
				if (!topic.startsWith('__cursor:')) return;
				const realTopic = topic.slice('__cursor:'.length);
				if (authorizationOnly) return invalidTopicReason(realTopic) ? 'INVALID_TOPIC' : await authorizeTopic(ws, realTopic, platform, { requireGrant: true }) ?? undefined;
				// The adapter only routes a client wire-subscribe to a `__`
				// topic when the app opted into `allowSystemTopicSubscribe`.
				// A client asking for the tap channel observes the room, so
				// with the grant gate armed the connection must already hold
				// the room itself.
				return await observe(ws, realTopic, platform, false, false) ?? undefined;
			},
			message(ws, ctx) {
				const data = cursorEnvelope(ctx);
				if (!data || typeof data.topic !== 'string') return;
				const { platform } = ctx;
				if (data.type === 'cursor') {
					// Membership gate: writing cursor state into a room requires
					// the live tap an authorized attach/subscribe installed, the
					// bundled cursor plugin's isSubscribed gate. Ungated, any
					// connected client could inject identity and position into
					// rooms it never joined, or keep writing after the room was
					// withdrawn from it.
					if (data.data !== undefined && isMember(ws, data.topic)) {
						tracker.update(ws, data.topic, data.data, platform);
					}
					return true;
				}
				// The client requests a snapshot on every open. Resend the catalog
				// and bulk state even when the adapter deduplicates a reconnecting
				// tab's subscribe-batch and skips the subscribe hook.
				if (data.type === 'cursor-snapshot') {
					// Fire-and-forget, so the rejection needs an owner here: an
					// unhandled one terminates the worker. The client asks once, so the
					// request waits for a platform.subscribe that still runs.
					answerSnapshotRequest(ws, data.topic, platform).catch(() => { /* snapshot is best-effort */ });
					return true;
				}
				// Client-reported viewport rect for culling. Routes ONLY to local
				// per-replica state (`tracker.viewport`); never relayed across Redis -
				// each replica culls its own local subscribers against the combined
				// local + peer cursor set, so a peer never needs the rect.
				if (data.type === 'cursor-viewport') {
					// Same membership gate as cursor updates.
					if (isMember(ws, data.topic)) tracker.viewport(ws, data.topic, data.rect);
					return true;
				}
			},
			close(ws, { platform }) {
				return tracker.remove(ws, platform);
			}
		}, ['subscribe'], { observerCheck: true })
	};

	return tracker;
}
