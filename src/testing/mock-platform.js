import { isNativeError, isArrayBuffer } from 'node:util/types';
import { throwUncarryableSeq } from '../shared/replay-sequence.js';
import { PLATFORM_MEMBERS } from 'svelte-adapter-uws/platform-contract';
import { trackedSubscribe, trackedUnsubscribe } from 'svelte-adapter-uws/subscriptions';
import { WS_SUBSCRIPTIONS } from '../shared/ws-subscriptions.js';
import { assertEnvelopeName, isFramableTopic } from '../shared/frame-topic.js';
import { collapseByCoalesceKey } from '../shared/_coalesce-batch.js';

/** Re-exported from the adapter. A member added there fails the parity test until the mock and both bus wraps provide it. */
export const PLATFORM_KEYS = PLATFORM_MEMBERS;

let mockProcesses = 0;

/** The options `authorizeDelivery` takes, as the adapter's test platform reads them. */
const DELIVERY_OPTION_KEYS = new Set(['maxPendingBytes', 'timeoutMs']);
const MAX_TIMER_MS = 2147483647;
const MAX_TOPIC_UNITS = 256;
const REQUEST_CLOSED_NEVER_SENT =
	'connection closed; the request frame was never sent [ADAPTER-ERR-REQUEST-CLOSED] See: https://svti.me/request-closed';

/** @param {unknown} topic @param {boolean} [allowNonAscii] */
function isValidWireTopic(topic, allowNonAscii = false) {
	if (typeof topic !== 'string' || topic.length === 0 || topic.length > MAX_TOPIC_UNITS) return false;
	if (allowNonAscii) return isFramableTopic(topic);
	for (let i = 0; i < topic.length; i++) {
		const c = topic.charCodeAt(i);
		if (c < 32 || c === 34 || c === 92 || c > 126) return false;
	}
	return true;
}

/** @param {unknown} topic @param {unknown} event @param {{seq?: unknown}} [options] */
function assertNames(topic, event, options) {
	if (typeof topic !== 'string' || typeof event !== 'string') throw new TypeError('Topic/event names must be strings.');
	publishSequence(options?.seq);
	assertEnvelopeName(topic);
	assertEnvelopeName(event);
}

/**
 * Refuse a topic and event as the adapter refuses them while it builds an
 * envelope, which is every member but `publish`: the topic completely, then
 * the event.
 * @param {unknown} topic
 * @param {unknown} event
 */
function assertEnvelopeNames(topic, event) {
	assertEnvelopeName(topic);
	assertEnvelopeName(event);
}

/**
 * Refuse a value the adapter cannot serialize into an envelope, with its
 * errors. `JSON.stringify` throws for a BigInt, a cycle or a throwing
 * `toJSON`, and that error reaches the caller as it is. For a function, a
 * symbol or a `toJSON` that returns undefined it returns undefined instead,
 * which the adapter refuses with a TypeError of its own. `undefined` is sent
 * as `null`.
 * @param {unknown} data
 */
function assertJsonData(data) {
	if (typeof JSON.stringify(data ?? null) !== 'string') {
		throw new TypeError('message data has no JSON form (a function or a symbol cannot be sent)');
	}
}

function assertNativeTopic(topic) {
	if (typeof topic !== 'string' && !isArrayBuffer(topic) && !ArrayBuffer.isView(topic)) {
		throw new Error('Text and data can only be passed by String, ArrayBuffer or ArrayBufferView.');
	}
}

// The public adapter has different legal spellings for publishing, sending
// history to one peer, and a single options object shared by a wire batch.
function publishSequence(value) {
	if (value === undefined || value === true || value === false) return value;
	if (value === null) return false;
	if (typeof value === 'number' || typeof value === 'bigint') {
		const n = Number(value);
		if (Number.isSafeInteger(n) && n >= 1) return n;
		if (value > Number.MAX_SAFE_INTEGER && (typeof value === 'bigint' || Number.isInteger(n))) throwUncarryableSeq(value);
	}
	throw new TypeError("publish seq must be a positive integer number or bigint (an explicit authority's value), " +
		'true (the in-memory counter), or false/null (no seq); received ' + (typeof value === 'string' ? JSON.stringify(value) : String(value)));
}

function assertSendSequence(seq) {
	if (seq === undefined || seq === null || seq === false) return;
	if (typeof seq === 'number' || typeof seq === 'bigint') { publishSequence(seq); return; }
	throw new TypeError("send seq must be an explicit positive integer number or bigint (a replay authority's value), " +
		'or false/null/absent for no seq; the send lanes never draw the in-memory counter');
}

function batchEntrySequence(value, index) {
	try { return publishSequence(value); }
	catch (err) {
		if (!(err instanceof TypeError)) throw err;
		throw new TypeError('batch entry ' + index + ': ' + err.message, { cause: err });
	}
}

/**
 * Create a mock platform that records publish/send calls.
 * Matches the core svelte-adapter-uws Platform interface.
 */
export function mockPlatform() {
	const pressureSubscribers = new Set();
	const publishRateSubscribers = new Set();
	const grants = new WeakMap();
	const coalescedAwaitingDrain = new WeakSet();
	const epochs = new Map();
	const topicSeqs = new Map();
	const topicSubscribers = new Map();
	let strictWireSubscribe = false;
	// Each wire call forwards its verified value with a fresh options object.
	// A spy may make other calls before forwarding the original arguments.
	const serializedValues = new WeakMap();
	function takeSerialized(options, data) {
		if (!serializedValues.has(options) || !Object.is(serializedValues.get(options), data)) return false;
		serializedValues.delete(options);
		return true;
	}
	function stampTopicSeq(value, topic) {
		const resolved = publishSequence(value);
		if (resolved === undefined || resolved === true) {
			const next = (topicSeqs.get(topic) ?? 0) + 1;
			topicSeqs.set(topic, next);
			return next;
		}
		return resolved === false ? null : resolved;
	}
	function addSubscriber(topic, ws) {
		let set = topicSubscribers.get(topic);
		if (!set) { set = new Set(); topicSubscribers.set(topic, set); }
		set.add(ws);
	}
	function removeSubscriber(topic, ws) {
		const set = topicSubscribers.get(topic);
		if (!set) return;
		set.delete(ws);
		if (set.size === 0) topicSubscribers.delete(topic);
	}
	function walkSubscribers(topic, fn) {
		const set = topicSubscribers.get(topic);
		if (!set) return;
		for (const ws of [...set]) {
			if (ws?._closed) {
				set.delete(ws);
				continue;
			}
			if (typeof ws?.isSubscribed === 'function') {
				let held = false;
				try { held = ws.isSubscribed(topic); } catch { set.delete(ws); continue; }
				if (!held) { set.delete(ws); continue; }
			}
			let ud;
			try { ud = typeof ws?.getUserData === 'function' ? ws.getUserData() : undefined; }
			catch { set.delete(ws); continue; }
			fn(ws, ud);
		}
		if (set.size === 0) topicSubscribers.delete(topic);
	}
	function forEachLiveSubscriber(topic, fn) {
		const walk = typeof p.forEachSubscriber === 'function' ? p.forEachSubscriber : walkSubscribers;
		walk(topic, fn);
	}
	function hasRecipient(topic, excludeWs) {
		if (excludeWs == null) return p.subscribers(topic) > 0;
		let found = false;
		forEachLiveSubscriber(topic, (ws) => {
			if (ws !== excludeWs) found = true;
		});
		return found;
	}
	/**
	 * Record through `publish` a value the caller has already serialized.
	 *
	 * @param {string} topic @param {string} event @param {unknown} data @param {object} options
	 */
	function publishSerialized(topic, event, data, options) {
		serializedValues.set(options, data);
		try {
			return p.publish(topic, event, data, options);
		} finally {
			serializedValues.delete(options);
		}
	}
	function recordSend(ws, topic, event, data, options) {
		assertEnvelopeNames(topic, event);
		assertJsonData(data);
		if (typeof ws?.getUserData === 'function') {
			try { ws.getUserData(); } catch { p.closedWsAborts++; return 2; }
		}
		if (ws?._closed) { p.closedWsAborts++; return 2; }
		p.sent.push({ ws, topic, event, data, options });
		return 1;
	}
	const p = {
		published: [],
		publishedBatches: [],
		sent: [],
		sentCoalesced: [],
		relayedCoalesced: [],
		deliveryAuthorization: null,
		requested: [],
		subscribed: [],
		unsubscribed: [],
		checkedSubscribe: [],
		// Verdict `checkSubscribe` returns. `null` allows, matching an adapter
		// with no app subscribe hook to consult; set a string to deny, which is
		// how a test drives the fail-closed paths.
		checkSubscribeDenial: null,
		wireSubscribeAuthorized: false,
		assertions: new Map(),
		metrics: null,
		connections: 0,
		requestId: '',
		traceContext: null,
		// Structural trace surface. `enabled: false` mirrors an adapter with
		// no provider configured. `traceOperations` records every run() and
		// `traceRestored` every context handed to withContext(), so a test can
		// assert what a consumer operation observed without a real provider.
		traceOperations: [],
		traceRestored: [],
		trace: {
			enabled: false,
			current: () => p.traceContext,
			extract: (carrier) => carrier ?? null,
			inject: (carrier, context = p.traceContext) => {
				if (context?.traceparent) carrier.traceparent = context.traceparent;
				if (context?.tracestate) carrier.tracestate = context.tracestate;
				return carrier;
			},
			run: (name, options, fn) => {
				p.traceOperations.push({ name, options });
				return fn(null);
			},
			withContext: (context, fn) => {
				p.traceRestored.push(context);
				return fn();
			}
		},
		// Mirror the adapter's default. `1024 * 1024` (1 MB) is the
		// post-next.19 default; tests that need a different cap can
		// reassign p.maxPayloadLength directly.
		maxPayloadLength: 1024 * 1024,
		// Framework-convention slot: svelte-realtime's auto-replay routing
		// reads `platform.replay`. Default `undefined`; tests that need to
		// drive replay paths reassign it directly.
		replay: undefined,
		// Framework-convention slots also forwarded by the bus wraps: an app
		// stashes its ioredis client on `platform.redis` and the presence
		// registry on `platform.presence`. Default `undefined`; the wrap-parity
		// test drives the forward-when-set behavior.
		redis: undefined,
		presence: undefined,
		// Framework-convention slot: svelte-realtime's clustered `live.smooth`
		// reads `platform.smooth` (the cross-instance smooth coordinator). Default
		// `undefined`; the wrap-parity test drives the forward-when-set behavior.
		smooth: undefined,
		// Framework-convention slot: layers that stamp or order by this
		// instance's clock read `platform.clockFence` (attachClockFence) to
		// stand down while the clock is fenced. Default undefined = no fence.
		clockFence: undefined,
		// Framework-convention slot: cluster-consistent / leader-stamped time
		// (attachClusterClock). Default undefined = no cluster clock.
		clusterClock: undefined,
		// platform.pressure stub. Default snapshot mirrors a healthy worker.
		// Tests drive transitions via _setPressure(snapshot).
		pressure: {
			sampledAt: null,
			active: false,
			value: 0,
			subscriberRatio: 0,
			publishRate: 0,
			memoryMB: 0,
			reason: 'NONE',
			psi: null,
			cpuThrottle: null,
			maxBufferedBytes: 0,
			backpressuredConnections: 0,
			droppedFrames: 0,
			droppedBytes: 0,
			egress: { deliveries: 0, bytes: 0, refusedTopic: 0, refusedTenant: 0 },
			topPublishers: []
		},
		// Mirrors the adapter's resolved protection posture default. A plain
		// reassignable field (not a getter) - tests set p.protection directly
		// to drive 'normal' -> 'elevated' -> 'siege' transitions and assert the
		// wrap forwards the live value, the same pattern closedWsAborts uses.
		protection: 'normal',
		onPressure(cb) {
			pressureSubscribers.add(cb);
			return () => pressureSubscribers.delete(cb);
		},
		onPublishRate(cb) {
			publishRateSubscribers.add(cb);
			return () => publishRateSubscribers.delete(cb);
		},
		_setPressure(snapshot) {
			p.pressure = snapshot;
			for (const cb of pressureSubscribers) {
				try { cb(snapshot); } catch { /* swallow */ }
			}
		},
		_emitPublishRate(events) {
			for (const cb of publishRateSubscribers) {
				try { cb(events); } catch { /* swallow */ }
			}
		},
		adviseReconnect() { return 0; },
		diagnostic() { return null; },
		isWarmupRequest() { return false; },
		metricsSnapshot() { return Promise.resolve(null); },
		introspect() {
			const pressure = p.pressure;
			return {
				connections: p.connections, closedWsAborts: p.closedWsAborts,
				protection: p.protection, maxPayloadLength: p.maxPayloadLength,
				versions: { adapter: null, protocolRevision: null, realtime: null, extensions: null },
				pressure: {
					sampledAt: pressure.sampledAt ?? null, active: pressure.active,
					reason: pressure.reason, value: pressure.value ?? 0,
					subscriberRatio: pressure.subscriberRatio, publishRate: pressure.publishRate,
					memoryMB: pressure.memoryMB, maxBufferedBytes: pressure.maxBufferedBytes ?? 0,
					backpressuredConnections: pressure.backpressuredConnections ?? 0,
					droppedFrames: pressure.droppedFrames ?? 0, droppedBytes: pressure.droppedBytes ?? 0,
					egress: {
						deliveries: pressure.egress?.deliveries ?? 0, bytes: pressure.egress?.bytes ?? 0,
						refusedTopic: pressure.egress?.refusedTopic ?? 0, refusedTenant: pressure.egress?.refusedTenant ?? 0
					}
				},
				assertions: Object.fromEntries(p.assertions), diagnostics: { retained: 0, recent: [] }
			};
		},
		grantPublish(ws, topic) {
			if (!isValidWireTopic(topic, true)) return false;
			try { ws.getUserData(); } catch { p.closedWsAborts++; return false; }
			grants.set(ws, topic);
			return true;
		},
		revokePublish(ws) {
			try { ws.getUserData(); } catch { return false; }
			return grants.delete(ws);
		},
		publishGrant(ws) {
			try { ws.getUserData(); } catch { return null; }
			return grants.get(ws) ?? null;
		},
		publishGame(senderWs, topic, event, data, id) {
			assertNativeTopic(topic);
			assertEnvelopeNames(topic, event);
			assertJsonData(data);
			const seq = stampTopicSeq(undefined, topic);
			if (id != null) JSON.stringify(id);
			let delivered = 0;
			forEachLiveSubscriber(topic, (ws) => {
				if (ws !== senderWs) {
					if (ws?._closed) {
						p.closedWsAborts++;
					} else {
						p.sent.push({ ws, topic, event, data, options: { seq }, id });
					}
					delivered++;
				}
			});
			return { seq, delivered };
		},
		bufferedAmount(_ws) {
			return 0;
		},
		// Mirrors adapter 0.5.5's `platform.closedWsAborts` counter.
		// Tests that want to simulate a non-zero value can reassign
		// `p.closedWsAborts` directly; the default zero matches a healthy
		// worker and keeps the parity-test surface symmetric with the
		// adapter's real platform shape.
		closedWsAborts: 0,
		// Clock and RNG the adapter projects onto its Platform from the
		// injectable runtime module, forwarded by the bus wraps so a wrapped
		// platform exposes the same seedable source. `now` / `monotonic` are
		// functions; `random` is the `{float, u32, uuid, bytes}` object. Plain
		// reassignable fields - a harness swaps these to drive a seeded clock /
		// RNG through the wrap and assert the forward stays live.
		now: () => Date.now(),
		monotonic: () => Date.now(),
		random: {
			float: () => Math.random(),
			u32: () => (Math.random() * 0x100000000) >>> 0,
			uuid: () => '00000000-0000-0000-0000-000000000000',
			bytes: (n) => Buffer.alloc(n)
		},
		// Mirrors the adapter's projected hybrid logical clock. A plain
		// reassignable function (not a getter) so a harness can swap in a
		// seeded stamp and assert the bus wrap forwards the live reference,
		// the same pattern now / monotonic / random use. Default returns a
		// fixed stamp shape so the parity surface stays populated.
		hlc: () => ({ wall: 0, logical: 0, nodeId: 'mock' }),
		// Names and values are refused as the adapter's platform refuses them,
		// before anything is recorded, so a test against the mock meets the
		// error production would throw.
		publish(topic, event, data, options) {
			const serialized = takeSerialized(options, data);
			assertNames(topic, event, options);
			if (!serialized) assertJsonData(data);
			stampTopicSeq(options == null ? undefined : options.seq, topic);
			p.published.push({ topic, event, data, options });
			return p.subscribers(topic) > 0;
		},
		publishBatched(messages, options) {
			// The entries the adapter would send, after a later value replaced
			// an earlier one under the same coalesce key, are all checked, each
			// entry's names and then its value, before the call is recorded, so a
			// refused batch leaves no partial record.
			if (!Array.isArray(messages) || messages.length === 0) return;
			const retained = collapseByCoalesceKey(messages);
			if (retained.length === 0) return;
			for (const m of retained) publishSequence(m.options == null ? undefined : m.options.seq);
			assertNativeTopic(retained[0].topic);
			for (const m of retained) {
				assertEnvelopeNames(m.topic, m.event);
				assertJsonData(m.data);
			}
			for (const m of retained) stampTopicSeq(m.options == null ? undefined : m.options.seq, m.topic);
			p.publishedBatches.push({ messages, options });
			for (const m of retained) {
				p.published.push({
					topic: m.topic,
					event: m.event,
					data: m.data,
					options: m.options,
					batched: true
				});
			}
		},
		// Binary methods record their logical JSON fallback; no native encoder runs here.
		publishWire(topic, event, data, wire, options) {
			const serialized = takeSerialized(options, data);
			assertNativeTopic(topic);
			assertEnvelopeNames(topic, event);
			if (!serialized) assertJsonData(data);
			void wire.state;
			void wire.capability;
			const { seq, compress, excludeWs, ...otherOptions } = options ?? {};
			if (seq !== undefined) otherOptions.seq = seq;
			if (excludeWs !== undefined) otherOptions.excludeWs = excludeWs;
			const delivered = publishSerialized(topic, event, data, { ...otherOptions, compress: compress === true });
			return excludeWs ? hasRecipient(topic, excludeWs) : delivered;
		},
		// An empty batch returns before any name is checked, as on the adapter.
		// Every entry's value is read and serialized before the first is
		// recorded, so a batch with one refused value records none.
		publishWireBatch(topic, event, entries, wire, options) {
			const opts = options == null ? options : {
				seq: options.seq, relay: options.relay, compress: options.compress, excludeWs: options.excludeWs
			};
			const onCommit = options?.onCommit;
			if (onCommit !== undefined && typeof onCommit !== 'function') throw new TypeError('publishWireBatch options.onCommit must be a function');
			if (typeof opts?.seq === 'number' || typeof opts?.seq === 'bigint') {
				throw new TypeError('publishWireBatch cannot take a numeric seq: one options object cannot carry one-seq-per-entry, so every entry would be stamped with the same value - a client that received only part of the batch reports it as a watermark and the resume floor then discards the rest. Put the seq on each entry instead ({ data, seq }, each an integer >= 1; in a multi-worker runtime with { seq: false, relay: false }), or use { seq: false }. { seq: true } keeps the single-worker counter, which already increments per entry');
			}
			publishSequence(opts?.seq);
			if (!Array.isArray(entries) || entries.length === 0) return false;
			const captured = entries.map((entry, index) => ({
				data: entry.data, excludeWs: entry.excludeWs, seq: batchEntrySequence(entry.seq, index)
			}));
			assertEnvelopeNames(topic, event);
			void wire.capability;
			for (const entry of captured) assertJsonData(entry.data);
			let delivered = false;
			let committed = 0;
			let failed = false;
			let failure;
			try {
				for (const { data, excludeWs, seq } of captured) {
					const local = { ...opts };
					if (seq !== undefined) local.seq = seq;
					if (excludeWs != null) local.excludeWs = excludeWs;
					serializedValues.set(local, data);
					try { delivered = p.publishWire(topic, event, data, wire, local) || delivered; }
					finally { serializedValues.delete(local); }
					committed++;
				}
			} catch (error) { failed = true; failure = error; }
			if (onCommit !== undefined) {
				try {
					for (let index = 0; index < committed; index++) {
						const { data, seq } = captured[index];
						onCommit({ index, data, seq });
					}
				} catch (error) {
					if (failed) throw new AggregateError([failure, error], 'publishWireBatch delivery failed and its onCommit threw');
					throw error;
				}
			}
			if (failed) throw failure;
			return delivered;
		},
		sendWire(ws, topic, event, data, wire, options) {
			const { seq, compress, ...recorded } = options ?? {};
			assertSendSequence(seq);
			if (typeof ws?.getUserData === 'function') {
				try { ws.getUserData(); } catch { p.closedWsAborts++; return 2; }
			}
			void wire.schemaVersion;
			if (seq !== undefined) recorded.seq = seq;
			return p.send(ws, topic, event, data, { ...recorded, compress: compress === true });
		},
		// Entries are sent one by one, as the adapter sends them to a connection
		// without the codec: the entries ahead of a refused value are recorded.
		sendWireBatch(ws, topic, event, entries, wire, options) {
			if (!Array.isArray(entries) || entries.length === 0) return 1;
			if (typeof ws?.getUserData === 'function') {
				try { ws.getUserData(); } catch { p.closedWsAborts++; return 2; }
			}
			assertEnvelopeNames(topic, event);
			// The batch JSON lane ignores seq. Preserve its options in the mock's
			// call history without applying single-send authority validation.
			const { compress, ...rest } = options ?? {};
			const recorded = { ...rest, compress: compress === true };
			let result = 1;
			for (const entry of entries) result = recordSend(ws, topic, event, entry.data, recorded);
			return result;
		},
		registerWireCodec() {},
		requestTopic(topic, event, data, options) {
			const targets = [];
			forEachLiveSubscriber(topic, (ws) => { targets.push(ws); });
			return Promise.all(targets.map((ws) =>
				p.request(ws, event, data, options)
					.then((reply) => ({ ok: true, reply }))
					.catch((err) => ({ ok: false, error: err && err.message ? err.message : String(err) }))
			));
		},
		send(ws, topic, event, data, options) {
			assertSendSequence(options?.seq);
			return recordSend(ws, topic, event, data, options);
		},
		// The mock has no backpressure, so the value is serialized by the call
		// that set it, and the adapter throws to that caller: the error
		// `JSON.stringify` threw, or its own TypeError for anything else.
		sendCoalesced(ws, payload) {
			if (typeof ws?.getUserData === 'function') {
				try { ws.getUserData(); } catch { p.closedWsAborts++; return; }
			}
			assertEnvelopeNames(payload?.topic, payload?.event);
			if (coalescedAwaitingDrain.has(ws)) return;
			let json;
			let failure;
			try { json = JSON.stringify(payload.data ?? null); }
			catch (err) { failure = err; }
			if (typeof json !== 'string') {
				throw isNativeError(failure) ? failure : new TypeError('sendCoalesced data has no JSON form');
			}
			if (ws?._closed) {
				p.closedWsAborts++;
				coalescedAwaitingDrain.add(ws);
				return;
			}
			p.sentCoalesced.push({ ws, ...payload });
		},
		// As the adapter's test platform: the names are checked in every mode,
		// the key is recorded as the string the relay carries, and with no
		// simulated cluster nothing reaches a sibling, so the value is never
		// serialized and the call reports false.
		relayCoalesced(topic, event, data, coalesceKey) {
			assertEnvelopeName(topic);
			assertEnvelopeName(event);
			p.relayedCoalesced.push({ topic, event, data, coalesceKey: coalesceKey == null ? '' : '' + coalesceKey });
			return false;
		},
		// Refused as the adapter refuses it, in the same order: one policy per
		// platform, a function, and only the options it reads. The mock
		// delivers nothing, so the policy is recorded and never called.
		authorizeDelivery(callback, options) {
			if (p.deliveryAuthorization !== null) throw new Error('Delivery authorization is already configured');
			if (typeof callback !== 'function') throw new TypeError('authorizeDelivery requires a function');
			if (options !== undefined && (options === null || typeof options !== 'object' || Array.isArray(options))) {
				throw new TypeError('authorizeDelivery options must be an object');
			}
			const values = options ?? {};
			for (const key of Object.keys(values)) {
				if (!DELIVERY_OPTION_KEYS.has(key)) throw new TypeError('Unknown authorizeDelivery option ' + key);
			}
			const bytes = values.maxPendingBytes;
			const timeout = values.timeoutMs;
			if (bytes != null && (!Number.isSafeInteger(bytes) || bytes <= 0)) throw new TypeError('Invalid authorizeDelivery maxPendingBytes');
			if (timeout != null && (!Number.isSafeInteger(timeout) || timeout <= 0 || timeout > MAX_TIMER_MS)) {
				throw new TypeError('Invalid authorizeDelivery timeoutMs');
			}
			p.deliveryAuthorization = { callback, options };
		},
		// A UUID, distinct per mock, as each adapter process has its own. A
		// plain field, so a test can reassign it to stand for another process,
		// or delete it to stand for an adapter without one.
		processId: '00000000-0000-4000-8000-' + (++mockProcesses).toString(16).padStart(12, '0'),
		// The adapter builds the request frame inside the promise it returns
		// and carries the event as a JSON string value, not as a name. So a value
		// `JSON.stringify` throws on rejects the call instead of throwing from
		// it, a function or a symbol is left out of the frame without a refusal,
		// and no event is refused for its characters.
		request(ws, event, data, options) {
			if (typeof ws?.getUserData === 'function') {
				try { ws.getUserData(); }
				catch {
					p.closedWsAborts++;
					return Promise.reject(new Error(REQUEST_CLOSED_NEVER_SENT));
				}
			}
			try { JSON.stringify({ event, data: data ?? null }); }
			catch (err) { return Promise.reject(err); }
			if (ws?._closed) {
				p.closedWsAborts++;
				return Promise.reject(new Error(REQUEST_CLOSED_NEVER_SENT));
			}
			p.requested.push({ ws, event, data, options });
			return Promise.resolve(undefined);
		},
		batch(messages) {
			for (const m of messages) publishSequence(m.options == null ? undefined : m.options.seq);
			return messages.map((m) => p.publish(m.topic, m.event, m.data, m.options));
		},
		// The envelope is built, and so refused, before the filter is asked.
		sendTo(filter, topic, event, data) {
			assertEnvelopeNames(topic, event);
			assertJsonData(data);
			return 0;
		},
		subscribers(topic) {
			assertNativeTopic(topic);
			let count = 0;
			forEachLiveSubscriber(topic, () => { count++; });
			return count;
		},
		// Walks live sockets subscribed through platform.subscribe(). Tests
		// that drive custom membership sets may still reassign this directly.
		forEachSubscriber(topic, fn) {
			walkSubscribers(topic, fn);
		},
		// subscribe/unsubscribe mirror the connection's SUBSCRIPTION REGISTRY,
		// as the adapter's own platform does. Recording the call without
		// touching the registry makes a revoked socket still read as
		// subscribed, so a membership gate that consults the registry looks
		// correct here and fails open - or closed - in production.
		async subscribe(ws, topic) {
			p.subscribed.push({ ws, topic });
			if (!isValidWireTopic(topic, true)) return 'INVALID_TOPIC';
			let ud;
			try { ud = ws.getUserData(); }
			catch { p.closedWsAborts++; return null; }
			const subs = ud?.[WS_SUBSCRIPTIONS];
			if (!(subs instanceof Set)) return 'INVALID_TOPIC';
			if (subs.has(topic)) {
				if (!ws._closed) addSubscriber(topic, ws);
				return null;
			}
			if (ws._closed) {
				p.closedWsAborts++;
				return null;
			}
			if (!trackedSubscribe(ws, topic)) {
				if (ws._closed) { p.closedWsAborts++; return null; }
				return 'RATE_LIMITED';
			}
			addSubscriber(topic, ws);
			return null;
		},
		unsubscribe(ws, topic) {
			p.unsubscribed.push({ ws, topic });
			let ud;
			try { ud = ws.getUserData(); }
			catch { p.closedWsAborts++; return false; }
			if (grants.get(ws) === topic) grants.delete(ws);
			const subs = ud?.[WS_SUBSCRIPTIONS];
			if (!(subs instanceof Set) || !subs.has(topic)) {
				if (!ws._closed) trackedUnsubscribe(ws, topic);
				removeSubscriber(topic, ws);
				return false;
			}
			if (ws._closed) {
				p.closedWsAborts++;
				removeSubscriber(topic, ws);
				return false;
			}
			const ok = trackedUnsubscribe(ws, topic);
			removeSubscriber(topic, ws);
			if (!ok) {
				p.closedWsAborts++;
				return false;
			}
			return true;
		},
		/**
		 * Records `options` as well as `(ws, topic)`. Dropping the third
		 * argument made the observer-lane flag unobservable, so no test in
		 * either repo could tell a lane that asks the observer question from
		 * one that does not - which is the whole distinction. The peer floor
		 * reads the flag, so a call site passing it on the wrong lane (or
		 * dropping it from the right one) changes production authorization.
		 * @param {any} ws
		 * @param {string} topic
		 * @param {{ requireGrant?: boolean }} [options]
		 */
		async checkSubscribe(ws, topic, options) {
			p.checkedSubscribe.push({ ws, topic, options });
			if (!isValidWireTopic(topic, !(options && options.requireGrant))) return 'INVALID_TOPIC';
			if (options?.requireGrant) {
				if (typeof ws?.getUserData === 'function') {
					let granted;
					try { granted = ws.getUserData()?.[WS_SUBSCRIPTIONS]; }
					catch { p.closedWsAborts++; return 'FORBIDDEN'; }
					if (p.wireSubscribeAuthorized && (!(granted instanceof Set) || !granted.has(topic))) return 'FORBIDDEN';
				} else if (p.wireSubscribeAuthorized) {
					return 'FORBIDDEN';
				}
			}
			return p.checkSubscribeDenial;
		},
		/** @param {'legacy' | 'strict'} [mode] */
		authorizeWireSubscribe(mode = 'legacy') {
			if (mode !== 'legacy' && mode !== 'strict') {
				throw new TypeError("authorizeWireSubscribe mode must be 'legacy' or 'strict'");
			}
			p.wireSubscribeAuthorized = true;
			if (mode === 'strict') strictWireSubscribe = true;
			return strictWireSubscribe ? 'strict' : 'legacy';
		},
		// The adapter's scoped helpers: options forwarded, counters default to 1,
		// each returns the publish result.
		topic(t) {
			return {
				publish: (event, data, options) => p.publish(t, event, data, options),
				created: (data, options) => p.publish(t, 'created', data, options),
				updated: (data, options) => p.publish(t, 'updated', data, options),
				deleted: (data, options) => p.publish(t, 'deleted', data, options),
				set: (value, options) => p.publish(t, 'set', value, options),
				increment: (amount = 1, options) => p.publish(t, 'increment', amount, options),
				decrement: (amount = 1, options) => p.publish(t, 'decrement', amount, options)
			};
		},
		// Mirrors the adapter's platform.topicEpoch. The mock returns the
		// baseline 0 for every topic; a test that drives the per-topic epoch
		// reassigns p.topicEpoch (e.g. to read a replay tracker's cache).
		topicEpoch(topic) {
			return epochs.get(topic) ?? 0;
		},
		bumpTopicEpoch(topic) {
			const previous = p.topicEpoch(topic);
			const drawn = p.random.u32();
			const next = drawn === previous ? (drawn + 1) >>> 0 : drawn;
			epochs.set(topic, next);
			return next;
		},
		reset() {
			p.published.length = 0;
			p.publishedBatches.length = 0;
			p.sent.length = 0;
			p.sentCoalesced.length = 0;
			p.relayedCoalesced.length = 0;
			p.deliveryAuthorization = null;
			p.requested.length = 0;
			p.subscribed.length = 0;
			p.unsubscribed.length = 0;
			p.checkedSubscribe.length = 0;
			p.wireSubscribeAuthorized = false;
			strictWireSubscribe = false;
			topicSeqs.clear();
		}
	};
	return p;
}
