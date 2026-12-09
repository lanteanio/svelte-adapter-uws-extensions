import { trackedSubscribe } from 'svelte-adapter-uws/subscriptions';
import { mockWs } from '../../src/testing/mock-ws.js';

export { mockWs };

export function subscribedWs(topic, userData = {}) {
	const ws = mockWs(userData);
	trackedSubscribe(ws, topic);
	return ws;
}
