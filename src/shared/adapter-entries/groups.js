import { preload } from '../adapter-sync.js';

await preload('subscriptions');
export const { createGroup } = await import('../../redis/groups.js');
