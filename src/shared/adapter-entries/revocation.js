import { preload } from '../adapter-sync.js';

await preload('plugins/revocation', 'connection');
export const { RevocationError, createRevocation } = await import('../../redis/revocation.js');
