/**
 * Shared helpers for the sorted-set and stream Redis replay backends.
 *
 * `parseReplayOptions(prefix, options)` validates and normalizes the
 * size/ttlSeconds/durability/minReplicas/replicationTimeoutMs fields. The prefix is
 * spliced into thrown error messages so the caller is identifiable.
 *
 * `ReplicationTimeoutError` is what a replicated publish throws when fewer
 * than `minReplicas` replicas acknowledged it (see replicated-writer.js).
 *
 * @module svelte-adapter-uws-extensions/shared/replay-helpers
 */
import { operationError } from './errors.js';
import { isTenantId, legacyResidueError, userIdExtractor } from './forget-identity.js';
import { isRoomOwnerEvent } from './room-owner-event.js';
import { SHARED_TOPIC_NS } from './tenant-topic.js';
import { redactConnectionUrl } from './sensitive.js';
import { MAX_RESUME_TOPICS, MAX_STORE_PAYLOAD_BYTES } from './caps.js';
import { describeValue } from './options.js';
import { checkResumeAccess, createResumeGrant } from './replay-gate.js';
import { monotonicNow } from './runtime.js';
import { EXTENSIONS_ERROR_IDS } from '../error-registry.js';
import { emitRegisteredFailure } from './diagnostic.js';
import { cutEchoedData, withoutCommandData } from './command-errors.js';
import { markReplayPlatform, noteResumeGeneration } from './topic-generation.js';

/** An erasure that could not inspect or remove every in-scope entry.
 * @param {number} removed Confirmed deletions, including work before a later failure.
 */
export function incompleteReplayErasure(removed) {
	return Object.assign(operationError('ERASURE_INCOMPLETE', 'redis replay: purgeUser could not confirm complete erasure'), {
		erasureIncomplete: true,
		removed
	});
}

/**
 * A purge that met a shared event of this user id without knowing its tenant.
 * Deleting it could take another tenant's data, so it stays and the purge fails.
 */
export function unscopedReplayErasure(store, removed) {
	return legacyResidueError('ERASURE_INCOMPLETE', `${store}: a shared event names no tenant and may hold this user`, removed);
}

/**
 * Whether an event of a topic in the erased tenant's scope is this user's, as
 * the extractors say. Null when it names the user on a shared topic and nobody
 * can tell its tenant. Without a tenant extractor a user id alone names a user
 * without a tenant. Throws what an extractor throws.
 */
export function ownsEvent(message, tenantId, userId, forgetUserId, forgetTenantId) {
	if (forgetUserId(message) !== userId) return false;
	if (!message.topic.startsWith(SHARED_TOPIC_NS)) return true;
	if (!forgetTenantId) return tenantId === null || null;
	const tenant = forgetTenantId(message);
	return isTenantId(tenant) ? tenant === tenantId : null;
}

/**
 * Reads whose event an event on a shared topic is, or null for an event without
 * a user. Throws for one it cannot attribute: once stored, no erasure could
 * tell whose it is. Null unless both extractors are set.
 * @returns {((message: { topic: string, event: string, data: unknown }) => { tenantId: string | null, userId: string } | null) | null}
 */
export function sharedReplayOwner(store, forgetUserId, forgetTenantId) {
	if (forgetTenantId !== undefined && typeof forgetTenantId !== 'function') {
		throw new Error(`${store}: forgetTenantId must be a function ({ topic, event, data }) => tenantId | null`);
	}
	if (!forgetUserId || !forgetTenantId) return null;
	const userOf = userIdExtractor(store, forgetUserId, true);
	return (message) => {
		if (isRoomOwnerEvent(message.topic, message.event, message.data)) return null;
		const userId = userOf(message);
		if (userId === null) return null;
		const tenantId = forgetTenantId(message);
		if (!isTenantId(tenantId)) {
			throw new TypeError(`${store}: forgetTenantId must return null or 1-64 characters of [a-zA-Z0-9_.:-] for a shared topic`);
		}
		return { tenantId, userId };
	};
}

/** In-flight authorization checks per resume frame. */
const RESUME_AUTH_CONCURRENCY = 32;
const RESUME_REPLAY_CONCURRENCY = 16;

/**
 * How often one resume hook may report topic-set truncation. Any socket can
 * send the frame at will, so this cannot be per-frame - but a process-lifetime
 * one-shot is the other extreme: a burst during startup silences every later
 * occurrence, including from other connections, for as long as the process
 * lives. The window is the middle: repeated enough to show a pattern in the
 * logs, bounded enough not to be the amplifier it guards against.
 */
const RESUME_TRUNCATION_WARN_INTERVAL_MS = 60_000;

/**
 * How often one resume hook may report failed gap-fills. A store outage or an
 * open breaker fails every topic of every reconnecting client at once, so the
 * report is windowed like the truncation one and carries the count instead.
 */
const RESUME_REPLAY_FAILURE_REPORT_INTERVAL_MS = 60_000;

/**
 * Thrown when `WAIT` reports fewer replicas than `minReplicas` within
 * `replicationTimeoutMs`. The data is in the master; callers should skip
 * the local broadcast so live consumers are not committed to state that
 * could be lost if the master fails before replicas catch up.
 */
export class ReplicationTimeoutError extends Error {
	constructor(ack, minReplicas, timeoutMs) {
		super(`replication timed out: ${ack}/${minReplicas} replicas acked within ${timeoutMs}ms`);
		this.name = 'ReplicationTimeoutError';
		this.code = 'REPLICATION_TIMEOUT';
		this.ack = ack;
		this.minReplicas = minReplicas;
		this.timeoutMs = timeoutMs;
	}
}

/**
 * Storage failures from publishIdempotent or publishBatch. Single publishes
 * report the redacted error in their outcome.
 */
export class ReplayStorageError extends Error {
	constructor(op, cause) {
		// The cause message can embed a connection DSN (pg auth/SSL failures,
		// ioredis target errors); redact so the password never reaches logs.
		super(`replay storage failed during ${op}: ${redactConnectionUrl(cutEchoedData(String(cause?.message ?? cause)))}`);
		this.name = 'ReplayStorageError';
		this.code = 'REPLAY_STORAGE_FAILED';
		this.op = op;
		// Redacted too. `util.inspect` prints `cause` - which is what
		// console.error(err) and every structured logger's error serializer
		// do - so attaching the raw original would hand the DSN straight
		// back to the logs this message was just cleaned for.
		this.cause = redactCause(cause);
	}
}

/**
 * A copy of `cause` with its string fields redacted, keeping the prototype
 * so `instanceof` checks on the original error class still hold.
 * @param {any} cause
 */
export function redactCause(cause) {
	// A Redis error names the command it answers; its arguments are the
	// payload, the topic keys and the script, and they stay out of the cause.
	cause = withoutCommandData(cause);
	if (!cause || typeof cause !== 'object') {
		return typeof cause === 'string' ? redactConnectionUrl(cause) : cause;
	}
	// Return the ORIGINAL when there is nothing to redact. Copying
	// unconditionally would break `err.cause === theErrorIThrew`, which is a
	// reasonable thing for a caller to check, and the copy only earns its
	// keep when it is actually hiding a credential.
	const msg = typeof cause.message === 'string' ? cause.message : '';
	const stk = typeof cause.stack === 'string' ? cause.stack : '';
	const safeMessage = redactConnectionUrl(msg);
	const safeStack = redactConnectionUrl(stk);
	let changed = safeMessage !== msg || safeStack !== stk;
	const properties = [];
	const redefined = new Set();
	if (typeof cause.message === 'string') redefined.add('message');
	if (typeof cause.stack === 'string') redefined.add('stack');
	for (const k of Reflect.ownKeys(cause)) {
		if (redefined.has(k)) continue;
		let desc;
		try {
			desc = Object.getOwnPropertyDescriptor(cause, k);
		} catch {
			continue;
		}
		if (!desc) continue;
		if ('value' in desc && typeof desc.value === 'string') {
			const value = k === 'input' && cause.code === 'ERR_INVALID_URL'
				? '[redacted: unparsable url]' : redactConnectionUrl(desc.value, k);
			if (value !== desc.value) {
				desc = { ...desc, value };
				changed = true;
			}
		}
		properties.push([k, desc]);
	}
	if (!changed) return cause;
	const safe = Object.create(Object.getPrototypeOf(cause));
	for (const [k, desc] of properties) {
		try { Object.defineProperty(safe, k, desc); } catch { /* never lose the cause over one property */ }
	}
	if (typeof cause.message === 'string') defineHidden(safe, 'message', safeMessage);
	if (typeof cause.stack === 'string') defineHidden(safe, 'stack', safeStack);
	return safe;
}

/**
 * @param {object} target
 * @param {string} key
 * @param {any} value
 */
function defineHidden(target, key, value) {
	Object.defineProperty(target, key, { value, writable: true, enumerable: false, configurable: true });
}

/**
 * Thrown by replay backends when the caller-supplied `data` cannot be
 * serialized to JSON (typically because it contains a `BigInt`, a circular
 * reference, or another value `JSON.stringify` refuses to encode). Distinct
 * from `ReplayStorageError` because this is a caller-input bug, not a
 * transient storage failure - so `localFanoutOnStorageFailure: true` does
 * NOT cause the publish to fall back to `platform.publish`. The local
 * fanout would either re-throw on its own serializer or silently degrade
 * the durability promise; neither is the right answer to malformed input.
 * Wraps the original `TypeError` from `JSON.stringify` in `.cause`.
 */
export class ReplaySerializationError extends Error {
	constructor(op, cause) {
		super(`replay payload could not be serialized during ${op}: ${redactConnectionUrl(cause?.message ?? String(cause))}`);
		this.name = 'ReplaySerializationError';
		this.code = 'REPLAY_SERIALIZATION_FAILED';
		this.op = op;
		this.cause = redactCause(cause);
	}
}

/**
 * Validate the replay options shared by the sorted-set and stream backends.
 * Returns normalized values with defaults filled in. Throws with the given
 * prefix in front of every error message so callers can identify which
 * backend is reporting.
 *
 * @param {string} prefix
 * @param {Record<string, any>} options
 * @returns {{ maxSize: number, ttl: number, replicated: boolean, minReplicas: number, replicationTimeoutMs: number, localFanoutOnStorageFailure: boolean }}
 */
export function parseReplayOptions(prefix, options) {
	if (options.size !== undefined) {
		if (typeof options.size !== 'number' || options.size < 1 || !Number.isInteger(options.size)) {
			throw new Error(`${prefix}: size must be a positive integer, got ${describeValue(options.size)}`);
		}
	}
	if (options.ttlSeconds !== undefined) {
		if (typeof options.ttlSeconds !== 'number' || options.ttlSeconds < 0 || !Number.isInteger(options.ttlSeconds)) {
			throw new Error(`${prefix}: ttlSeconds must be a non-negative integer, got ${describeValue(options.ttlSeconds)}`);
		}
	}
	if (options.durability !== undefined && options.durability !== 'replicated') {
		throw new Error(`${prefix}: durability must be 'replicated' or undefined, got ${describeValue(options.durability)}`);
	}
	const replicated = options.durability === 'replicated';
	let minReplicas = 1;
	let replicationTimeoutMs = 1000;
	if (replicated) {
		if (options.minReplicas !== undefined) {
			if (typeof options.minReplicas !== 'number' || !Number.isInteger(options.minReplicas) || options.minReplicas < 1) {
				throw new Error(`${prefix}: minReplicas must be a positive integer, got ${describeValue(options.minReplicas)}`);
			}
			minReplicas = options.minReplicas;
		}
		if (options.replicationTimeoutMs !== undefined) {
			if (typeof options.replicationTimeoutMs !== 'number' || !Number.isInteger(options.replicationTimeoutMs) || options.replicationTimeoutMs < 0) {
				throw new Error(`${prefix}: replicationTimeoutMs must be a non-negative integer, got ${describeValue(options.replicationTimeoutMs)}`);
			}
			replicationTimeoutMs = options.replicationTimeoutMs;
		}
	}
	if (options.localFanoutOnStorageFailure !== undefined &&
		typeof options.localFanoutOnStorageFailure !== 'boolean') {
		throw new Error(`${prefix}: localFanoutOnStorageFailure must be a boolean, got ${describeValue(options.localFanoutOnStorageFailure)}`);
	}
	// Number.isInteger, not `typeof === 'number'`: NaN is a number and
	// `NaN < 1` is false, so NaN would pass a typeof-only guard and then make
	// every `bytes > maxDataBytes` comparison false, silently disabling the
	// very cap it configures.
	if (options.maxDataBytes !== undefined &&
		(!Number.isInteger(options.maxDataBytes) || options.maxDataBytes < 1)) {
		throw new Error(`${prefix}: maxDataBytes must be a positive integer (bytes), got ${describeValue(options.maxDataBytes)}`);
	}
	return {
		maxSize: options.size || 1000,
		ttl: options.ttlSeconds || 0,
		replicated,
		minReplicas,
		replicationTimeoutMs,
		maxDataBytes: options.maxDataBytes ?? MAX_STORE_PAYLOAD_BYTES,
		localFanoutOnStorageFailure: options.localFanoutOnStorageFailure === true
	};
}

/**
 * Shared `hooks.ws.resume` hook body for the replay stores. Loops over the
 * client's per-topic lastSeenSeqs. For each topic it compares the client's
 * presented epoch (ctx.lastSeenEpochs, threaded by the adapter; absent ->
 * the baseline 0) to the topic's stored epoch. On a MATCH it gap-fills via
 * the store's replay() pipeline, which already detects + emits truncation
 * per topic. On a MISMATCH the seq space reset since the client last saw
 * it, so it SKIPS gap-fill for that topic and emits a `rehydrate` marker on
 * the same `__replay:{topic}` channel the client already handles for
 * `truncated`/`denied`, telling the client to drop its stale offset and
 * re-read from scratch instead of being served a reset seq space as if it
 * were contiguous.
 *
 * Additive epoch semantics: a topic the client presented NO epoch for (old
 * client, or one that never received an epoch) is always a match and
 * gap-fills exactly as before - never compared against the stored epoch, so
 * the byte-identical old path is preserved even though the first publish
 * bumps a fresh topic's epoch 0 -> 1. Only a presented integer epoch that
 * differs from the stored one is a reset.
 *
 * Resume is the reconnect-storm hot path, so the store round-trips are
 * batched: every needed epoch read goes through ONE `currentEpochs` call
 * (one pipeline/query round trip instead of one per topic), and the
 * per-topic gap-fills run through a bounded worker pool (at most
 * `RESUME_REPLAY_CONCURRENCY` concurrent `replay()` calls) so large topic
 * sets cannot exhaust client in-flight limits. Each topic's own frame order
 * is preserved by its replay call, and topics settle independently: a
 * failing topic is omitted from `covered` so the adapter falls back to its
 * conservative pre-window floor for that topic while sibling topics keep
 * their watermarks. The failing topic's client gets an `end` frame with
 * `truncated: true` so it rehydrates instead of waiting on a gap-fill that
 * never comes, and the failure is reported as a windowed diagnostic that
 * carries a count and the error's name and code, never a topic or message.
 *
 * Covered watermark: resolves `{ [topic]: highestSeqCovered }` for every topic
 * it gap-filled, where the value is the seq the store's `replay()` reported
 * covering. The adapter's recovery barrier reads this return value to dedup
 * the live frames it buffered during the resume window EXACTLY (a frame with
 * seq <= the watermark was already delivered by the gap-fill and is skipped;
 * anything newer flushes). A topic that was NOT gap-filled - a rehydrate
 * mismatch, or a replay that reported nothing (denied) - is simply absent
 * from the map, so the adapter falls back to its conservative pre-window
 * floor for that topic (at-least-once rather than a gap).
 *
 * @param {{
 *   currentEpochs: (topics: string[]) => Promise<Map<string, number>>,
 *   replay: (ws: any, topic: string, sinceSeq: number, platform: any, reqId?: any, epoch?: number, preAuthorized?: symbol) => Promise<number | undefined>,
 *   onTruncate?: () => void
 * }} store
 * @returns {(ws: any, ctx: any) => Promise<Record<string, number> | undefined>}
 */
export function createResumeHook({ currentEpochs, replay, authorize = checkResumeAccess, onTruncate }) {
	// Per-hook, NOT module-global. A module-level latch is shared by every
	// store in the process and by every test file that touches one, which made
	// the report both order-dependent and permanently silenced after whoever
	// happened to trigger it first. `-Infinity` so the first occurrence always
	// reports.
	let truncationWarnedAt = -Infinity;
	let replayFailureReportedAt = -Infinity;
	let replayFailuresUnreported = 0;
	return async (ws, ctx) => {
		if (!ctx || !ctx.lastSeenSeqs || !ctx.platform) return;
		markReplayPlatform(ctx.platform);
		const presented = (ctx.lastSeenEpochs && typeof ctx.lastSeenEpochs === 'object')
			? ctx.lastSeenEpochs
			: null;
		// Cap the client-presented topic set: the resume frame is raw wire
		// input and every accepted topic costs pre-authorization state and
		// queries. Truncate rather than reject, so the legitimate prefix
		// still resumes.
		//
		// Built by iterating, NOT `Object.entries(...).slice(...)`, because
		// Object.entries materializes the whole client-supplied map first -
		// which is the allocation spike the bound exists to prevent.
		const entries = [];
		let truncated = false;
		for (const topic in ctx.lastSeenSeqs) {
			if (!Object.prototype.hasOwnProperty.call(ctx.lastSeenSeqs, topic)) continue;
			if (entries.length >= MAX_RESUME_TOPICS) {
				truncated = true;
				break;
			}
			entries.push([topic, ctx.lastSeenSeqs[topic]]);
		}
		if (truncated) {
			// Count every overflowing frame even while its operator log is
			// throttled. This callback is wired to a label-free counter by all
			// three stores, so client-controlled topic names never become
			// metric labels.
			onTruncate?.();
			// A silently partial `covered` map reads to the client as "these
			// are your watermarks" when the rest were never looked at. This is
			// an OPERATOR-side report only: the map is consumed by the adapter
			// per topic and never forwarded, so there is nowhere in the current
			// wire contract to hand the client an overflow marker it could act
			// on. A client whose topic set exceeds the bound must be given a
			// smaller one; the log is what surfaces that.
			const nowMs = monotonicNow();
			if (nowMs - truncationWarnedAt >= RESUME_TRUNCATION_WARN_INTERVAL_MS) {
				truncationWarnedAt = nowMs;
				emitRegisteredFailure(EXTENSIONS_ERROR_IDS.RESUME_TOPICS_TRUNCATED, {
					attributes: { accepted: MAX_RESUME_TOPICS, intervalMs: RESUME_TRUNCATION_WARN_INTERVAL_MS }
				});
			}
		}
		// Authorize BEFORE any per-topic work. Without this, an unauthorized
		// topic name still reached currentEpochs, whose stores memoize every
		// topic they are asked about - so a spray of forged names evicted the
		// real topics' memoized epochs, and the next `subscribed` ack carried
		// epoch 0 for a topic whose real epoch had climbed, sending healthy
		// clients into a full rehydrate instead of a gap-fill. replay() is
		// then called with the trust token and does not gate again, so the
		// client sees one denial per denied topic, not two. The gate here is
		// the plain check, not the observer lane a direct replay() asks: see
		// checkResumeAccess for why.
		// Bounded concurrency, not a serial loop: these checks are per-topic
		// independent, and `platform.checkSubscribe` runs the app's subscribe
		// hook, which is commonly DB-backed. Serially at MAX_RESUME_TOPICS a
		// 1ms-latency authorizer takes over two minutes for one client frame,
		// and the adapter awaits this hook inline in the message handler.
		const authorized = [];
		const verdicts = new Array(entries.length);
		let next = 0;
		async function authWorker() {
			while (next < entries.length) {
				const i = next++;
				verdicts[i] = await authorize(ws, entries[i][0], ctx.platform, ctx.reqId);
			}
		}
		const workers = [];
		for (let i = 0; i < Math.min(RESUME_AUTH_CONCURRENCY, entries.length); i++) workers.push(authWorker());
		await Promise.all(workers);
		for (let i = 0; i < entries.length; i++) {
			if (verdicts[i]) authorized.push(entries[i]);
		}

		const epochTopics = [];
		if (presented !== null) {
			for (const [topic] of authorized) {
				if (Number.isInteger(presented[topic])) epochTopics.push(topic);
			}
		}
		const have = epochTopics.length > 0 ? await currentEpochs(epochTopics) : null;
		/** @type {Map<string, number | null>} */
		const resumedEpochs = new Map();
		const grant = createResumeGrant(resumedEpochs);
		const pendingFills = [];
		for (const [topic, sinceSeq] of authorized) {
			// Normalize wire-supplied sinceSeq. Reject non-integers (fractional,
			// NaN, Infinity, non-number) by falling through to 0 (resume from
			// start). Negative values also fall through; the store's replay()
			// validates internally as defense-in-depth.
			const seq = Number.isInteger(sinceSeq) && sinceSeq >= 0 ? sinceSeq : 0;
			const want = presented && Number.isInteger(presented[topic]) ? presented[topic] : null;
			if (want !== null) {
				const haveEpoch = /** @type {Map<string, number>} */ (have).get(topic) ?? -1;
				const wireEpoch = haveEpoch >= 0 ? haveEpoch : null;
				resumedEpochs.set(topic, wireEpoch);
				if (haveEpoch < 0 || want !== haveEpoch) {
					ctx.platform.send(ws, '__replay:' + topic, 'rehydrate', { epoch: wireEpoch });
					continue;
				}
			}
			// The presented epoch goes along, so the store checks it again in the
			// same read as the entries: a reset between the compare above and that
			// read answers truncated rather than the new numbering.
			pendingFills.push({ topic, seq, want: want === null ? undefined : want });
		}
		// Prototype-free so a hostile topic name (e.g. __proto__) still lands
		// as an own property instead of being silently swallowed by the
		// Object.prototype setter, which would drop that topic's watermark.
		/** @type {Record<string, number>} */
		const covered = Object.create(null);
		let nextFill = 0;
		let failed = 0;
		let firstFailure;
		async function replayWorker() {
			while (nextFill < pendingFills.length) {
				const item = pendingFills[nextFill++];
				try {
					const wm = await replay(ws, item.topic, item.seq, ctx.platform, ctx.reqId, item.want, grant);
					if (typeof wm === 'number') covered[item.topic] = wm;
				} catch (err) {
					// Per-topic settlement: one failing topic must not discard
					// watermarks already collected for sibling topics. The topic
					// stays out of `covered`, and its client is told the gap
					// cannot be filled, so it re-reads instead of waiting.
					if (failed++ === 0) firstFailure = err;
					resumedEpochs.set(item.topic, null);
					try {
						ctx.platform.send(ws, '__replay:' + item.topic, 'end', { reqId: ctx.reqId ?? undefined, truncated: true });
					} catch { /* a send that throws on this socket must not stop the other topics */ }
				}
			}
		}
		const replayWorkers = [];
		for (let i = 0; i < Math.min(RESUME_REPLAY_CONCURRENCY, pendingFills.length); i++) replayWorkers.push(replayWorker());
		await Promise.all(replayWorkers);
		for (const [topic, epoch] of resumedEpochs) noteResumeGeneration(ctx.platform, topic, epoch);
		if (failed > 0) {
			replayFailuresUnreported += failed;
			const nowMs = monotonicNow();
			if (nowMs - replayFailureReportedAt >= RESUME_REPLAY_FAILURE_REPORT_INTERVAL_MS) {
				replayFailureReportedAt = nowMs;
				const count = replayFailuresUnreported;
				replayFailuresUnreported = 0;
				// redact: true keeps the error's name and code and drops its
				// message, which can echo a key or command argument naming the topic.
				emitRegisteredFailure(EXTENSIONS_ERROR_IDS.RESUME_REPLAY_FAILED, {
					error: firstFailure,
					redact: true,
					attributes: { failed: count, intervalMs: RESUME_REPLAY_FAILURE_REPORT_INTERVAL_MS }
				});
			}
		}
		return covered;
	};
}
