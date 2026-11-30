import { isUint8Array } from 'node:util/types';
import { monotonicNow, setTimer, clearTimer } from '../shared/runtime.js';

// The capabilities a connection advertised, in the slot the adapter keeps
// them. Registered symbol, so it is the adapter's key regardless of module
// duplication.
const WS_CAPS = Symbol.for('adapter-uws.ws.caps');

// One report per codec and failure kind per interval, then one summary.
const REPORT_INTERVAL_MS = 60_000;
// Bound on tracked codec and failure-kind pairs; the oldest is dropped past it.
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
	/** @type {Map<string, { until: number, repeated: number }>} */
	const windows = new Map();
	/** @type {Set<any>} */
	const timers = new Set();
	// The frame the bus is handing to publishWire; the encode runs inside
	// that call.
	/** @type {any} */
	let receivingPlatform = null;
	let receivingTopic = '';

	// Local subscribers of the topic that advertise the capability: the
	// connections that received JSON in place of the binary frame.
	function capableSubscribers(capability) {
		const platform = receivingPlatform;
		if (platform === null || typeof platform.forEachSubscriber !== 'function') return null;
		let count = 0;
		try {
			platform.forEachSubscriber(receivingTopic, (ws, ud) => {
				const caps = (ud ?? ws.getUserData())[WS_CAPS];
				if (caps && caps.has(capability)) count++;
			});
		} catch { return null; }
		return count;
	}

	function failed(capability, failure) {
		const key = capability + '\0' + failure;
		const at = monotonicNow();
		const open = windows.get(key);
		if (open !== undefined && at < open.until) {
			open.repeated++;
			return;
		}
		if (open === undefined && windows.size >= MAX_TRACKED_FAILURES) {
			const oldest = windows.keys().next().value;
			if (oldest !== undefined) windows.delete(oldest);
		}
		const state = { until: at + REPORT_INTERVAL_MS, repeated: 0 };
		windows.delete(key);
		windows.set(key, state);
		report({ failure, capability, connections: capableSubscribers(capability), repeated: 0 });
		const timer = setTimer(() => {
			timers.delete(timer);
			if (windows.get(key) === state) windows.delete(key);
			if (state.repeated > 0) report({ failure, capability, connections: null, repeated: state.repeated });
		}, REPORT_INTERVAL_MS);
		timers.add(timer);
		if (timer && typeof timer.unref === 'function') timer.unref();
	}

	function contain(wire) {
		const capability = String(wire.capability);
		return Object.create(wire, {
			encode: {
				value: function encode(event, data, state) {
					let payload;
					try {
						payload = state === undefined ? wire.encode(event, data) : wire.encode(event, data, state);
					} catch {
						failed(capability, 'encode-threw');
						return null;
					}
					if (payload instanceof Uint8Array || payload == null || isUint8Array(payload)) return payload;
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
		 * Register a codec for the receive path. A stateful codec is kept as
		 * it is: the buses relay only stateless shared codecs, and a declined
		 * frame cannot stand in for a stateful encode that failed after it
		 * advanced a connection's state.
		 * @param {any} wire
		 */
		register(wire) {
			codecs.set(wire.capability, wire.state ? wire : contain(wire));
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
			for (const timer of timers) clearTimer(timer);
			timers.clear();
			windows.clear();
			receivingPlatform = null;
			receivingTopic = '';
		}
	};
}
