import { isUtf8 } from 'node:buffer';
import { types } from 'node:util';
import { WS_SUBSCRIPTIONS } from '../shared/ws-subscriptions.js';

/**
 * Create a mock WebSocket that mimics the uWS/vite wrapper API.
 * Call ws.close() to simulate a dead socket whose close handler never fired.
 * After close(), native socket operations throw, except close() and end(), which
 * do nothing then. The user data remains available.
 *
 * The subscription-registry slot is stamped at construction, exactly as the
 * adapter's handler stamps it on connection-open. Tracked subscription helpers
 * charge this registry while native membership stays in `_topics`.
 *
 * @param {Record<string, any>} [userData]
 */
export function mockWs(userData = {}) {
	const topics = new Set();
	if (!userData[WS_SUBSCRIPTIONS]) userData[WS_SUBSCRIPTIONS] = new Set();
	let closed = false;
	function assertOpen(read) {
		if (!closed) return;
		throw new Error(read
			? 'ws.' + read + '() was called after the connection closed. In the close hook, read ctx.subscriptions instead.'
			: 'Invalid access of closed uWS.WebSocket/SSLWebSocket.');
	}
	function topicName(topic) {
		if (typeof topic === 'string') return topic;
		if (ArrayBuffer.isView(topic)) return Buffer.from(topic.buffer, topic.byteOffset, topic.byteLength).toString();
		return Buffer.from(topic).toString();
	}
	function sent() { assertOpen(); return 1; }
	// An invalid close request throws on a closed socket too, as in the adapter.
	function end(code, reason) {
		if (code !== undefined && !(Number.isInteger(code) && ((code >= 1000 && code <= 1003) || (code >= 1007 && code <= 1014) || (code >= 3000 && code <= 4999)))) {
			throw new TypeError('a close code must be 1000-1003, 1007-1014 or 3000-4999');
		}
		if (reason !== undefined && reason !== null) {
			const bytes = typeof reason === 'string' ? Buffer.from(reason)
				: ArrayBuffer.isView(reason) ? new Uint8Array(reason.buffer, reason.byteOffset, reason.byteLength)
				: types.isAnyArrayBuffer(reason) ? new Uint8Array(reason) : null;
			if (!bytes || !isUtf8(bytes)) throw new TypeError('a close reason must be a string or UTF-8 bytes');
			if (code === undefined && bytes.length > 0) throw new TypeError('a close reason needs a close code');
		}
		closed = true;
	}
	return {
		getUserData: () => userData,
		subscribe: (topic) => { assertOpen(); topics.add(topicName(topic)); return true; },
		unsubscribe: (topic) => { assertOpen(); return topics.delete(topicName(topic)); },
		isSubscribed: (topic) => { assertOpen('isSubscribed'); return topics.has(topicName(topic)); },
		getTopics: () => { assertOpen('getTopics'); return [...topics]; },
		send: sent,
		ping: sent,
		sendFirstFragment: sent,
		sendFragment: sent,
		sendLastFragment: sent,
		// No network and no other subscribers in this isolated socket.
		publish: () => { assertOpen(); return false; },
		getRemoteAddress: () => { assertOpen(); return Uint8Array.of(127, 0, 0, 1).buffer; },
		getRemoteAddressAsText: () => { assertOpen(); return new TextEncoder().encode('127.0.0.1').buffer; },
		getRemotePort: () => { assertOpen(); return 0; },
		end,
		cork(callback) { assertOpen(); callback(); return this; },
		getBufferedAmount: () => { assertOpen(); return 0; },
		close: () => { closed = true; },
		get _closed() { return closed; },
		_topics: topics
	};
}
