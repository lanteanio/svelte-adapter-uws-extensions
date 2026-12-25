import { WS_SUBSCRIPTIONS } from '../shared/ws-subscriptions.js';

/**
 * Create a mock WebSocket that mimics the uWS/vite wrapper API.
 * Call ws.close() to simulate a dead socket whose close handler never fired.
 * After close(), native socket operations throw. The user data remains available.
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
		end: () => { assertOpen(); closed = true; },
		cork(callback) { assertOpen(); callback(); return this; },
		getBufferedAmount: () => { assertOpen(); return 0; },
		close: () => { assertOpen(); closed = true; },
		get _closed() { return closed; },
		_topics: topics
	};
}
