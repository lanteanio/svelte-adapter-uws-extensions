import { receiptJson } from './receipt-data.js';
import { assertEnvelopeName } from './frame-topic.js';

/**
 * Where svelte-realtime installs `(topic, event, data) => void` on a platform
 * to run server-side consumers (effects, derived streams, aggregates,
 * webhooks) for a coalesced value another instance relayed. The buses call it
 * once per value, with or without a local subscriber.
 */
export const RECEIVED_COALESCED = Symbol.for('svelte-realtime.received-coalesced.v1');

/**
 * Prepare a relay-only coalesced value with the platform's name and data rules.
 * @param {string} instanceId
 * @param {string} topic
 * @param {string} event
 * @param {unknown} data
 * @param {string | null | undefined} coalesceKey
 */
export function prepareCoalescedEnvelope(instanceId, topic, event, data, coalesceKey) {
	// Both names are checked for type before either for content, as the
	// production platform's relayCoalesced does.
	if (typeof topic !== 'string' || typeof event !== 'string') throw new TypeError('Topic/event names must be strings.');
	assertEnvelopeName(topic);
	assertEnvelopeName(event);
	const key = coalesceKey == null ? '' : '' + coalesceKey;
	const json = JSON.stringify(data ?? null);
	if (typeof json !== 'string') throw new TypeError('message data has no JSON form (a function or a symbol cannot be sent)');
	return { env: { instanceId, coalesced: true, topic, event, coalesceKey: key }, json };
}

/**
 * Keep the serialized value intact while adding optional trace metadata.
 * @param {Record<string, unknown>} env
 * @param {string | undefined} [dataJson]
 */
export function stringifyRelayEnvelope(env, dataJson) {
	if (dataJson === undefined && env.data !== null && typeof env.data === 'object') {
		dataJson = receiptJson(env.data);
		if (dataJson !== undefined) env = { ...env, data: undefined };
	}
	const json = JSON.stringify(env);
	return dataJson === undefined ? json : json.slice(0, -1) + ',"data":' + dataJson + '}';
}

/**
 * Append the normalized trace fields from runTraceOperation to an encoded
 * relay object, keeping the plain bytes available for the envelope size cap.
 * @param {string} json
 * @param {{ traceparent: string, tracestate?: string }} context
 */
export function appendRelayTrace(json, context) {
	return json.slice(0, -1) + ',' + JSON.stringify(context).slice(1);
}
