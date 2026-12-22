import { preload } from '../adapter-sync.js';

await preload('subscriptions');
export const {
	PLATFORM_KEYS, WS_CAPS, WS_COALESCED, WS_PENDING_REQUESTS, WS_PLATFORM, WS_REQUEST_ID_KEY,
	WS_SESSION_ID, WS_STATS, WS_SUBSCRIPTIONS, collapseByCoalesceKey, completeEnvelope, createChaosState,
	createScopedTopic, esc, isValidWireTopic, mockPgClient, mockPlatform, mockRedisClient, mockWs,
	resolveRequestId, wrapBatchEnvelope
} = await import('../../testing/index.js');
