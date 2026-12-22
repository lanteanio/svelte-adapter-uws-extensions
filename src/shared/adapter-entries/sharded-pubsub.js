import { preload } from '../adapter-sync.js';

await preload('platform-contract', 'subscriptions');
export const { createShardedBus } = await import('../../redis/sharded-pubsub.js');
