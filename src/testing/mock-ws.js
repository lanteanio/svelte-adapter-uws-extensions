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
	function assertOpen() {
		if (closed) throw new Error('Invalid access of closed uWS.WebSocket/SSLWebSocket.');
	}
	return {
		getUserData: () => userData,
		subscribe: (topic) => { assertOpen(); topics.add(topic); return true; },
		unsubscribe: (topic) => { assertOpen(); return topics.delete(topic); },
		isSubscribed: (topic) => { assertOpen(); return topics.has(topic); },
		getTopics: () => { assertOpen(); return [...topics]; },
		send: () => { assertOpen(); return 1; },
		cork(callback) { assertOpen(); callback(); return this; },
		getBufferedAmount: () => { assertOpen(); return 0; },
		close: () => { closed = true; },
		get _closed() { return closed; },
		_topics: topics
	};
}
