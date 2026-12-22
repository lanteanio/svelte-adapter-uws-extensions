import { preload } from '../adapter-sync.js';

await preload('platform-contract');
export const { createPublishRateAggregator } = await import('../../redis/publish-rate.js');
