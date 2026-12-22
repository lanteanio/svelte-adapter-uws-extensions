import { isUint8Array } from 'node:util/types';
import { monotonicNow, setTimer, clearTimer } from '../shared/runtime.js';

// The capabilities a connection advertised, in the slot the adapter keeps
// them. Registered symbol, so it is the adapter's key regardless of module
// duplication.
const WS_CAPS = Symbol.for('adapter-uws.ws.caps');

// One report per codec and failure kind per interval, then one summary.
const REPORT_INTERVAL_MS = 60_000;
// Keep active windows and their pending timers bounded during codec churn.
const MAX_TRACKED_FAILURES = 1024;

/**
 * The wire codecs one bus re-encodes relayed frames with.
 *
 * A peer relays a `shared: true` publishWire as its logical event plus the
 * codec's capability, and the receiving bus hands the codec registered under
 * that capability to `platform.publishWire`. No application caller is on the
 * stack there, and a codec exception would lose the frame for every local
 * subscriber, JSON ones included. So the codec handed over is a stand-in whose
 * `encode` contains the registered one: a throw, or a result that is not a
 * Uint8Array, null or undefined, declines the frame (null), which the adapter
 * delivers as the JSON envelope to every subscriber. The encode runs before
 * the adapter stamps or sends anything, so no recipient gets the frame twice,
 * and the next frame is encoded again.
 *
 * A failure goes to `report` once per codec and failure kind per minute;
 * failures inside that minute are counted and reported in one summary when it
 * ends. The codec's error is never reported: its message can echo the
 * payload. An encode that succeeds pays for the stand-in's call and one
 * result check; everything else here runs only on a failure.
 *
 * @param {(attributes: { failure: string, capability: string, connections: number | null, repeated: number }) => void} report
 */
export function createRelayCodecs(report) {
	/** @type {Map<string, any>} capability -> codec handed to publishWire */
	const codecs = new Map();
	/** @type {Map<string, { until: number, repeated: number, capability: string, failure: string, timer: any }>} */
	const windows = new Map();
	// The frame the bus is handing to publishWire; the encode runs inside
	// that call.
	/** @type {any} */
	let receivingPlatform = null;
	let receivingTopic = '';

	// Local subscribers of the topic that advertise the capability: the
	// connections that received JSON in place of the binary frame.
	function capableSubscribers(capability) {
		const platform = receivingPlatform;
		let count = 0;
		try {
			if (platform === null || typeof platform.forEachSubscriber !== 'function') return null;
			platform.forEachSubscriber(receivingTopic, (ws, ud) => {
				const caps = (ud ?? ws.getUserData())[WS_CAPS];
				if (caps && caps.has(capability)) count++;
			});
		} catch { return null; }
		return count;
	}

	function finish(key, state) {
		if (windows.get(key) !== state) return;
		windows.delete(key);
		clearTimer(state.timer);
	}

	function summarize(state) {
		if (state?.repeated > 0) report({ failure: state.failure, capability: state.capability, connections: null, repeated: state.repeated });
	}

	function failed(capability, failure) {
		const key = capability + '\0' + failure;
		const at = monotonicNow();
		const open = windows.get(key);
		if (open && at < open.until) { open.repeated++; return; }
		let expired = open;
		if (open) finish(key, open);
		if (windows.size >= MAX_TRACKED_FAILURES) {
			// Creation order is deadline order. A timer may be ready while
			// the event loop is still draining receive callbacks.
			const [oldKey, oldest] = windows.entries().next().value;
			if (oldest.until > at) return;
			expired = oldest;
			finish(oldKey, oldest);
		}
		const state = { until: at + REPORT_INTERVAL_MS, repeated: 0, capability, failure, timer: null };
		windows.set(key, state);
		state.timer = setTimer(() => {
			if (windows.get(key) !== state) return;
			finish(key, state);
			summarize(state);
		}, REPORT_INTERVAL_MS);
		state.timer?.unref?.();
		// Diagnostics may call application code. Commit the new window first.
		summarize(expired);
		report({ failure, capability, connections: capableSubscribers(capability), repeated: 0 });
	}

	function contain(wire) {
		const capability = String(wire.capability);
		// The stand-in cannot read private fields of a codec class, so the
		// adapter never reaches a getter or method of the class through it.
		return Object.create(wire, {
			capability: { value: capability },
			schemaVersion: { value: wire.schemaVersion },
			shared: { value: wire.shared },
			state: { value: undefined },
			canEncode: { value: typeof wire.canEncode === 'function' ? (event, data) => wire.canEncode(event, data) : undefined },
			encode: {
				value: function encode(event, data, state) {
					let payload;
					try {
						payload = state === undefined ? wire.encode(event, data) : wire.encode(event, data, state);
					} catch {
						failed(capability, 'encode-threw');
						return null;
					}
					if (payload == null || isUint8Array(payload)) return payload;
					failed(capability, 'invalid-payload');
					return null;
				}
			}
		});
	}

	return {
		/** Look a relayed frame's codec up here, by its capability. */
		codecs,
		/**
		 * Register a codec for the receive path. Only stateless codecs are kept
		 * for relayed wire re-encoding: a stateful codec cannot be contained
		 * without risking per-connection state drift, so registering one omits
		 * it here (and removes any earlier stateless entry for the capability)
		 * and any wire envelope naming it falls through to JSON delivery.
		 * @param {any} wire
		 */
		register(wire) {
			if (wire.state) {
				codecs.delete(wire.capability);
				return;
			}
			codecs.set(wire.capability, contain(wire));
		},
		/**
		 * Name the frame about to go to `platform.publishWire`, so a failure
		 * can count the subscribers it reached as JSON.
		 * @param {any} platform
		 * @param {string} topic
		 */
		receiving(platform, topic) {
			receivingPlatform = platform;
			receivingTopic = topic;
		},
		/** Drop pending summaries and open intervals; registered codecs stay. */
		reset() {
			for (const state of windows.values()) clearTimer(state.timer);
			windows.clear();
			receivingPlatform = null;
			receivingTopic = '';
		}
	};
}
