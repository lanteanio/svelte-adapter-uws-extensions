import { preload } from '../adapter-sync.js';

await preload('platform-contract', 'subscriptions');
export const { createNotifyBridge } = await import('../../postgres/notify.js');
