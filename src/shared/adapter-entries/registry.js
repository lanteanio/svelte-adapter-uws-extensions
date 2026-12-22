import { preload } from '../adapter-sync.js';

await preload('connection');
export const { createConnectionRegistry } = await import('../../redis/registry.js');
