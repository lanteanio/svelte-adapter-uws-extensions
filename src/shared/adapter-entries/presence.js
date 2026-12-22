import { preload } from '../adapter-sync.js';

await preload('connection', 'subscriptions', 'plugins/presence');
export const { WsClosedError, createPresence } = await import('../../redis/presence.js');
