/**
 * Resolve + validate the public cursor options into the frozen internal
 * config the Redis-backed cursor tracker closes over.
 *
 * @module svelte-adapter-uws-extensions/redis/cursor/options
 */

import { assertBooleanOption } from '../../shared/options.js';
import { createSnapshotRateLimit } from '../../shared/snapshot-rate-limit.js';
import { handleRejection, synchronous } from '../../shared/callbacks.js';

let maxMoversInertWarned = false;

/**
 * Fail-closed default projection for catalog and join frames. Only a stable,
 * JSON-safe `id` is copied. Every display/profile field requires an explicit
 * application allowlist.
 * @param {unknown} obj
 * @returns {Record<string, string | number>}
 */
function defaultCursorSelect(obj) {
	const selected = {};
	if (!obj || typeof obj !== 'object') return selected;
	let value;
	try {
		if (!Object.prototype.hasOwnProperty.call(obj, 'id')) return selected;
		value = obj.id;
	} catch {
		return selected;
	}
	if (typeof value !== 'string' && !(typeof value === 'number' && Number.isFinite(value))) {
		return selected;
	}
	selected.id = value;
	return selected;
}

/**
 * @typedef {Object} ResolvedCursorOptions
 * @property {number} maxDataBytes
 * @property {number} maxConnections
 * @property {number} maxTopics
 * @property {number} maxTopicLength
 * @property {number} throttleMs
 * @property {number} topicThrottleMs
 * @property {number} maxMovers
 * @property {number} snapshotIntervalMs
 * @property {(userData: any) => any} select
 * @property {number} cursorTtl
 * @property {(data: any) => ({ x: number, y: number } | null)} position
 * @property {(data: any) => ({ x: number, y: number } | null)} finitePosition
 * @property {number} minMove
 * @property {number} settleMs
 * @property {number} tremblingMs
 * @property {boolean} bpEnabled
 * @property {number} bpMaxBufferedBytes
 * @property {boolean} viewportEnabled
 * @property {number} viewportPadding
 * @property {number} viewportCell
 * @property {boolean} perSubscriberWalk
 * @property {import('../../shared/snapshot-rate-limit.js').SnapshotRateLimit | null} snapshots
 */

/**
 * Apply defaults, run every validation throw, and derive the position
 * extractors plus the per-subscriber-walk flag from the public cursor
 * options. Pure: no I/O and no shared state, so the same input always yields
 * the same frozen config. createCursor destructures the result back into the
 * same local names its body already used.
 *
 * @param {import('../cursor.js').RedisCursorOptions} [options]
 * @returns {ResolvedCursorOptions}
 */
export function resolveCursorOptions(options = {}) {
	const maxDataBytes = options.maxDataBytes ?? 8192;
	if (!Number.isInteger(maxDataBytes) || maxDataBytes < 1) {
		throw new Error('redis cursor: maxDataBytes must be a positive integer');
	}
	const maxConnections = options.maxConnections ?? 1_000_000;
	const maxTopics = options.maxTopics ?? 1_000_000;
	for (const [name, value] of Object.entries({ maxConnections, maxTopics })) {
		if (!Number.isInteger(value) || value < 1) throw new Error(`redis cursor: ${name} must be a positive integer`);
	}
	const maxTopicLength = options.maxTopicLength ?? 256;
	if (!Number.isInteger(maxTopicLength) || maxTopicLength < 1) {
		throw new Error('redis cursor: maxTopicLength must be a positive integer');
	}
	const throttleMs = options.throttle ?? 16;
	const topicThrottleMs = options.topicThrottle ?? 16;
	const maxMovers = options.maxMovers ?? 64;
	if (maxMovers !== Infinity && (!Number.isInteger(maxMovers) || maxMovers < 1)) {
		throw new Error('cursor: maxMovers must be a positive integer or Infinity');
	}
	if (options.maxMovers !== undefined && options.maxMovers !== null && maxMovers !== Infinity && topicThrottleMs === 0 && !maxMoversInertWarned) {
		maxMoversInertWarned = true;
		console.warn(
			'[extensions] cursor: maxMovers has no effect with topicThrottle: 0, because the bound ' +
			'counts movers per tick and topicThrottle: 0 sends every move at once with no tick. ' +
			'Set a topicThrottle above 0 to bound fan-out per topic.'
		);
	}
	const snapshotIntervalMs = options.snapshotIntervalMs ?? 100;
	// Zero-config cursors announce only the connection's `id`. An explicit
	// select is the application's own policy and its result is used as-is.
	// Any falsy select takes the default, as in the adapter's in-memory plugin.
	const select = synchronous(options.select) || defaultCursorSelect;
	if (typeof select !== 'function') {
		throw new Error('redis cursor: select must be a function');
	}
	const cursorTtl = options.ttlSeconds ?? 30;

	// Read {x, y} out of the app's cursor `data` for the jitter filter. The
	// default reads finite `data.x` / `data.y`; an app whose payload nests
	// coordinates elsewhere overrides it. Returning null (or throwing) opts a
	// single frame out of filtering - it is always delivered - so a
	// coordinate-less or malformed frame is never silently dropped. Mirrors the
	// in-memory cursor plugin's `position` option.
	const position = typeof options.position === 'function'
		? options.position
		: (data) =>
				data && typeof data.x === 'number' && typeof data.y === 'number'
					&& Number.isFinite(data.x) && Number.isFinite(data.y)
					? { x: data.x, y: data.y }
					: null;

	// Extract a finite {x, y} for the jitter filter. Wraps `position` with a
	// finiteness guard so a non-finite or unextractable coordinate yields null
	// (treated as "always deliver") rather than letting a NaN comparison
	// silently fail open and corrupt the `lastSentPos` anchor. Only called when
	// minMove > 0.
	const finitePosition = (data) => {
		let p = null;
		try { p = position(data); } catch { p = null; }
		if (p && (typeof p.x !== 'number' || typeof p.y !== 'number'
			|| !Number.isFinite(p.x) || !Number.isFinite(p.y))) {
			handleRejection(p);
			p = null;
		}
		return p;
	};

	// Jitter filter (opt-in). Drop a cursor move at ingest when it has not moved
	// at least `minMove` (Chebyshev distance) from the LAST BROADCAST position,
	// so a burst of sub-threshold wobble around a point is never fanned out (and
	// never relayed across instances). The distance is in the units `position`
	// returns and is measured against what the subscriber last actually saw (the
	// last committed flush), so a slow drift still delivers every `minMove`
	// units. When movement then stops, a debounced settle delivers the final
	// resting position once - even if it is within `minMove` of the last
	// broadcast - so a still cursor is never left stranded at a stale point; an
	// exact repeat stays dropped because the settle sends nothing when the rest
	// position equals the last broadcast. 0 (default) disables it. For
	// integer-pixel cursor data, `minMove: 1` drops exact-repeat frames at no
	// visual cost; raise to 2-4 to suppress sub-pixel wobble from high-DPI
	// input. Off by default because the right threshold depends on the app's
	// coordinate scale (1 board unit can be many on-screen pixels when zoomed in).
	const minMove = options.minMove ?? 0;

	// Quiet time before the jitter filter sends where a cursor rests. After a real
	// move it follows the per-cursor throttle cadence (one ~60 Hz frame when
	// throttling is off), because a smoothing viewer draws the cursor on at its last
	// speed until then. Once the rest position is out, a hand that goes on trembling
	// waits several frames of a slow screen: a client sends one move per frame, so
	// anything shorter would take each of them for the end of the movement.
	const settleMs = throttleMs > 0 ? throttleMs : 16;
	const tremblingMs = Math.max(100, 2 * throttleMs);

	if (typeof throttleMs !== 'number' || !Number.isFinite(throttleMs) || throttleMs < 0) {
		throw new Error('redis cursor: throttle must be a non-negative number');
	}
	if (typeof topicThrottleMs !== 'number' || !Number.isFinite(topicThrottleMs) || topicThrottleMs < 0) {
		throw new Error('redis cursor: topicThrottle must be a non-negative number');
	}
	if (typeof snapshotIntervalMs !== 'number' || !Number.isFinite(snapshotIntervalMs) || snapshotIntervalMs < 0) {
		throw new Error('redis cursor: snapshotIntervalMs must be a non-negative number');
	}
	if (typeof cursorTtl !== 'number' || !Number.isFinite(cursorTtl) || cursorTtl < 1) {
		throw new Error('redis cursor: ttlSeconds must be a positive number (seconds)');
	}
	if (options.position !== undefined && typeof options.position !== 'function') {
		throw new Error('redis cursor: position must be a function');
	}
	if (typeof minMove !== 'number' || !Number.isFinite(minMove) || minMove < 0) {
		throw new Error('redis cursor: minMove must be a non-negative number');
	}

	// Backpressure-aware per-subscriber drop (opt-in). When enabled, a topic's
	// flush switches from the shared combined frame to a per-subscriber walk over
	// THIS instance's local subscriber set, skipping any subscriber whose queued
	// bytes exceed `maxBufferedBytes` for the current flush. Cursors are
	// latest-value, so a skipped subscriber catches up on the next flush with the
	// latest coalesced positions - it renders one cadence later, never
	// accumulating a backlog. Off by default: the zero-config path keeps the
	// shared combined-frame fan-out and pays nothing.
	// `viewport: true` / `backpressure: true` are shorthand for `{ enabled: true }`
	// with defaults. A bare object with tuning keys but no `enabled` is almost
	// certainly a forgotten `enabled: true`, so it throws below rather than
	// silently culling nothing.
	const bp = options.backpressure === true ? { enabled: true } : (options.backpressure || {});
	const vp = options.viewport === true ? { enabled: true } : (options.viewport || {});

	const bpEnabled = bp.enabled === true;
	const bpMaxBufferedBytes = bp.maxBufferedBytes ?? 1024 * 1024;

	// Viewport culling (opt-in). When enabled, the per-subscriber walk sends each
	// reporting subscriber only the moving cursors inside its last reported
	// viewport rect (plus a padding overscan), culled against the COMBINED
	// local + peer cursor set this flush assembles. A subscriber that never
	// reports a rect is treated as whole-board and is never culled - the
	// per-subscriber opt-in that makes culling safe by construction. The reported
	// rect is in the board's own coordinate space; only the overscan is widened by
	// 1/zoom when zoomed out so it stays roughly constant on screen.
	const viewportEnabled = vp.enabled === true;
	const viewportPadding = vp.padding ?? 256;
	const viewportCell = vp.cell ?? 256;

	for (const name of ['viewport', 'backpressure']) {
		const val = options[name];
		if (val !== undefined && val !== null && typeof val !== 'boolean' && typeof val !== 'object') {
			throw new Error(`redis cursor: ${name} must be true or an options object`);
		}
	}
	// Read with `=== true`, so `enabled: 'true'` would silently leave the
	// section off. A nested null is "not set", as at the top level.
	assertBooleanOption('redis cursor: backpressure.enabled', bp.enabled);
	assertBooleanOption('redis cursor: viewport.enabled', vp.enabled);
	if (bp.maxBufferedBytes != null && bp.enabled == null) {
		throw new Error('redis cursor: backpressure.maxBufferedBytes is set but backpressure.enabled is not - did you mean { enabled: true }?');
	}
	if (
		bp.maxBufferedBytes != null &&
		(!Number.isInteger(bpMaxBufferedBytes) || bpMaxBufferedBytes < 1)
	) {
		throw new Error('redis cursor: backpressure.maxBufferedBytes must be a positive integer');
	}
	if ((vp.padding != null || vp.cell != null) && vp.enabled == null) {
		throw new Error('redis cursor: viewport.padding/cell is set but viewport.enabled is not - did you mean { enabled: true }?');
	}
	if (
		vp.padding != null &&
		(typeof viewportPadding !== 'number' || !Number.isFinite(viewportPadding) || viewportPadding < 0)
	) {
		throw new Error('redis cursor: viewport.padding must be a non-negative number');
	}
	if (
		vp.cell != null &&
		(typeof viewportCell !== 'number' || !Number.isFinite(viewportCell) || viewportCell <= 0)
	) {
		throw new Error('redis cursor: viewport.cell must be a positive number');
	}

	// Single boolean the flush hot path branches on. When false, the flush takes
	// the unchanged shared combined-frame path; when true a topic with at least
	// one reporter (or any topic, under backpressure) takes the per-subscriber
	// walk instead.
	const perSubscriberWalk = bpEnabled || viewportEnabled;
	const snapshots = createSnapshotRateLimit('redis cursor', options.snapshotRateLimit);

	return Object.freeze({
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
	});
}
