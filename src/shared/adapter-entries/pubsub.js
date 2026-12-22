import { preload } from '../adapter-sync.js';

await preload('platform-contract', 'subscriptions');
export const { createPubSubBus } = await import('../../redis/pubsub.js');
