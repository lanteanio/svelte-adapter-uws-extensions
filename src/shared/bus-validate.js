/**
 * Inbound bus envelope validation.
 *
 * Bus subscribers (Redis pub/sub, Postgres LISTEN/NOTIFY, etc.) accept
 * messages from a shared transport and forward them to the local
 * platform via `activePlatform.publish(...)`. Without validation, any
 * actor with bus write access (compromised app, shared Redis ACL,
 * accidental public binding, hostile DBA) can:
 *
 *   - Inject a giant envelope that ties up the worker on JSON.parse +
 *     republish (DoS).
 *   - Send a non-string `topic` / `event` that crashes downstream
 *     `esc(topic)` / `JSON.stringify` paths.
 *   - Send a topic with control characters that survives the bus and
 *     surprises log dashboards / admin tools.
 *   - Inject an attacker-controlled topic on every cluster node from a
 *     single PUBLISH.
 *
 * The wire-level subscribe gate in adapter handler.js blocks
 * client-initiated subscribes to `__`-prefixed system topics by
 * default, so the cross-cluster fan-out chain is already broken at the
 * subscribe side. This helper hardens the bus side as defense in
 * depth: size cap, topic/event shape validation, optional system-topic
 * denylist with an explicit allowlist for the bus's own internal
 * channels (e.g. pubsub's `__realtime` degraded/recovered events).
 */

import { isFramableTopic, MAX_WIRE_TOPIC_UNITS } from './frame-topic.js';
import { defineOptions, describeValue, option } from './options.js';

const DEFAULT_MAX_ENVELOPE_BYTES = 1024 * 1024; // 1 MB
const MAX_EVENT_LEN = 256;

/**
 * Mirror of svelte-adapter-uws/files/utils.js#isValidWireTopic for its
 * unconditional rejections: non-empty string, at most 256 chars, no
 * control bytes (< 32), no `"` (34), no `\\` (92). The last two would
 * crash the adapter's publish path inside `esc(topic)`; rejecting at the
 * bus boundary fails fast instead of throwing inside the subscriber's
 * republish loop. Kept inline here so the extensions package does not
 * import deep into the adapter (peer dependency).
 *
 * Note: non-ASCII rejection is opt-in on the adapter side
 * (`allowNonAsciiTopics`) and is NOT mirrored here, since server-side
 * code legitimately produces topics with localized labels (e.g.
 * `__signal:José`) that the bus then relays.
 *
 * @param {unknown} topic
 * @returns {boolean}
 */
export function isValidBusTopic(topic) {
	if (typeof topic !== 'string' || topic.length === 0 || topic.length > MAX_WIRE_TOPIC_UNITS) return false;
	return isFramableTopic(topic);
}

/**
 * @typedef {Object} BusValidatorOptions
 * @property {number} [maxBytes=1048576] - Reject envelopes whose raw
 *   bytes exceed this length. Applied BEFORE JSON.parse so the parser
 *   never sees attacker-stuffed payloads.
 * @property {boolean} [allowSystemTopics=false] - When false (default),
 *   reject any topic starting with `__` apart from the explicit
 *   allowlist. Foreign actors with bus write access cannot inject
 *   forged `__signal:*`, `__rpc`, or plugin-internal frames. Apps
 *   that legitimately bus-relay user-defined `__`-prefixed topics
 *   (rare) can opt back in via `allowSystemTopics: true`.
 * @property {string[]} [allowedSystemTopics=[]] - Exact-match topic
 *   names that bypass the system-topic denylist. The bus owner adds
 *   its own `systemChannel` here (e.g. `__realtime`) so the bus can
 *   relay its own degraded/recovered events even when external `__`
 *   topics are denied.
 * @property {string} [label='bus'] - Owning module name, used to prefix
 *   option-validation errors so an operator sees which store refused the
 *   value rather than a bare sentence.
 */

const validateOptions = defineOptions({
	factory: 'createBusValidator',
	label: 'bus validator',
	types: 'BusValidatorOptions in shared/bus-validate.d.ts'
}, {
	maxBytes: option.known,
	allowSystemTopics: option.boolean,
	allowedSystemTopics: option.stringArray,
	label: option.string
});

/**
 * Build a per-bus validator. Each subscriber holds one instance and
 * calls its methods in the message handler before forwarding to the
 * local platform.
 *
 * @param {BusValidatorOptions} [options]
 */
export function createBusValidator(options = {}) {
	options = validateOptions(options);
	// Number.isInteger, not `typeof === 'number' && > 0`: NaN IS a number and
	// `NaN > 0` is false, so the typeof form quietly selected the 1 MB default
	// for `0`, `-1`, `'65536'` and `NaN` alike. A deployment that believed it
	// had set a 64 KB bound ran with 1 MB and nothing anywhere said so - the
	// failure mode a byte cap exists to make impossible. Presence already
	// threw on its own copy of this option; the shared validator is where the
	// rest of the buses get the same answer. Mirrors `parseReplayOptions`.
	if (options.maxBytes !== undefined &&
		(!Number.isInteger(options.maxBytes) || options.maxBytes < 1)) {
		throw new Error(
			`${options.label ?? 'bus'}: maxEnvelopeBytes must be a positive integer (bytes), got ${describeValue(options.maxBytes)}`
		);
	}
	const maxBytes = options.maxBytes ?? DEFAULT_MAX_ENVELOPE_BYTES;
	const allowSystemTopics = options.allowSystemTopics === true;
	/** @type {Set<string>} */
	const explicitAllow = new Set(Array.isArray(options.allowedSystemTopics) ? options.allowedSystemTopics : []);

	return {
		/**
		 * The effective inbound byte cap. Exposed so a module can hold its
		 * OUTBOUND payloads to the same bound it enforces on the way in -
		 * publishing an envelope every peer will drop is a silent
		 * split-brain, and the sender is the only side that can report it.
		 */
		maxBytes,

		/**
		 * Pre-parse size guard. Pass the byte length of the raw message
		 * (not the parsed object). Returns true to proceed, false to
		 * drop the message (the caller should bump a parse-error metric
		 * and skip).
		 *
		 * **Prefer `acceptRaw(message)`** for new callsites - it
		 * computes the byte length internally and removes the off-by-
		 * encoding foot-gun where a caller passes `.length` (character
		 * count, not byte count) on a UTF-8 string with multi-byte
		 * characters. Existing call sites have been migrated to
		 * `acceptRaw`; this entry point is retained for backward
		 * compatibility and may be removed in a future major.
		 *
		 * @param {number} bytes
		 * @deprecated Use `acceptRaw(message)` instead.
		 */
		acceptSize(bytes) {
			return typeof bytes === 'number' && bytes >= 0 && bytes <= maxBytes;
		},

		/**
		 * Pre-parse size guard that computes byte length internally
		 * from the raw message. Accepts string (encoded as UTF-8 byte
		 * length), Buffer, Uint8Array, or any other ArrayBuffer view.
		 * Returns false for any other input shape (drop the message).
		 *
		 * This is the preferred entry point for new bus subscribers -
		 * pass the raw message you received from the transport and
		 * the validator handles the encoding nuance. The pre-this-
		 * change `acceptSize(bytes)` API was a foot-gun: a caller who
		 * passed `message.length` on a UTF-8 string with multi-byte
		 * characters (Asian text, emoji) under-counted the actual byte
		 * length and the cap silently failed open.
		 *
		 * @param {unknown} message
		 */
		acceptRaw(message) {
			if (typeof message === 'string') {
				if (message.length * 3 <= maxBytes) return true;
				if (message.length > maxBytes) return false;
				return Buffer.byteLength(message) <= maxBytes;
			}
			if (Buffer.isBuffer(message)) {
				return message.byteLength <= maxBytes;
			}
			if (ArrayBuffer.isView(message)) {
				return /** @type {ArrayBufferView} */ (message).byteLength <= maxBytes;
			}
			return false;
		},

		/**
		 * Post-parse envelope check. Returns true if the envelope is
		 * safe to republish on the local platform. Validates:
		 *  - topic shape (string, 1-256 chars, no control chars, quotes, backslashes, or lone surrogates)
		 *  - event shape (string, 1-256 chars, same framable-wire character rules as topic)
		 *  - `__`-prefix policy (off when allowSystemTopics=false unless
		 *    the topic is in the explicit allowlist)
		 *
		 * The `data` field is not inspected: any JSON-encodable shape
		 * is acceptable. Apps that need stricter data validation should
		 * wrap their own check around the platform.publish path.
		 *
		 * @param {unknown} topic
		 * @param {unknown} event
		 */
		acceptEnvelope(topic, event) {
			if (!isValidBusTopic(topic)) return false;
			if (typeof event !== 'string' || event.length === 0 || event.length > MAX_EVENT_LEN || !isFramableTopic(event)) return false;
			if (!allowSystemTopics &&
				/** @type {string} */ (topic).charCodeAt(0) === 95 &&
				/** @type {string} */ (topic).charCodeAt(1) === 95 &&
				!explicitAllow.has(/** @type {string} */ (topic))) {
				return false;
			}
			return true;
		}
	};
}
